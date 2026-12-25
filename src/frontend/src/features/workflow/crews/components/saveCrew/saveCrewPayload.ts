/**
 * What "Save crew" sends: the canvas cleaned up (duplicates and dangling
 * edges dropped, task configs completed) plus the crew's execution settings.
 * Pure: no store, no network.
 */
import { isAxiosError } from 'axios';
import type { Edge, Node } from 'reactflow';
import type { CrewExecutionState } from '../../../../../store/crewExecution/types';
import type { CrewSaveData } from '../../../../../types/workflow/crew';

/** The execution settings a saved crew carries. */
export type CrewExecutionSettings = Pick<
  CrewExecutionState,
  'processType' | 'reasoningEnabled' | 'reasoningLLM' | 'reasoningConfig' | 'managerLLM'
>;

/** The nodes with each id kept once, first occurrence first. */
export function dedupeNodes(nodes: Node[]): Node[] {
  const seen = new Set<string>();
  return nodes.filter(node => {
    if (seen.has(node.id)) return false;
    seen.add(node.id);
    return true;
  });
}

/** The edges with each source → target pair kept once, first occurrence first. */
export function dedupeEdges(edges: Edge[]): Edge[] {
  const seen = new Set<string>();
  return edges.filter(edge => {
    const key = `${edge.source}-${edge.target}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

/** Only the edges whose both ends are among `nodes`. */
export function edgesBetween(edges: Edge[], nodes: Node[]): Edge[] {
  const nodeIds = new Set(nodes.map(n => n.id));
  return edges.filter(edge => nodeIds.has(edge.source) && nodeIds.has(edge.target));
}

/** Where each kind of node keeps its database id. */
const ENTITY_ID_SOURCES = {
  agent: { nodeType: 'agentNode', dataKey: 'agentId', idPattern: /^agent-(\d+)/ },
  task: { nodeType: 'taskNode', dataKey: 'taskId', idPattern: /^task-(\d+)/ },
} as const;

/** A node's numeric id: from its data, else from an `agent-123…` style node id. */
function numericEntityId(node: Node, dataKey: string, idPattern: RegExp): string | null {
  const fromData = node.data?.[dataKey];
  if (fromData !== undefined && fromData !== null && !isNaN(Number(fromData))) {
    return String(Number(fromData));
  }
  const match = node.id.match(idPattern);
  return match ? match[1] : null;
}

/** The distinct numeric agent or task ids on the canvas. */
export function collectEntityIds(nodes: Node[], kind: keyof typeof ENTITY_ID_SOURCES): string[] {
  const { nodeType, dataKey, idPattern } = ENTITY_ID_SOURCES[kind];
  const ids = nodes
    .filter(node => node.type === nodeType)
    .map(node => numericEntityId(node, dataKey, idPattern))
    .filter(Boolean) as string[];
  return Array.from(new Set(ids));
}

/**
 * A task node with a complete config. `config.llm_guardrail` is ONLY the
 * user's explicit choice (null when never enabled); the top-level
 * `llm_guardrail` stays as the LLM's suggestion for the UI toggle and is
 * never promoted into the config. Top-level `markdown` wins over the config's.
 */
export function prepareTaskNodeForSave(node: Node): Node {
  if (node.type !== 'taskNode') return node;
  const existingConfig = node.data?.config || {};
  const llmGuardrail = existingConfig.llm_guardrail !== undefined ? existingConfig.llm_guardrail : null;
  return {
    ...node,
    data: {
      ...node.data,
      llm_guardrail: node.data?.llm_guardrail ?? null,
      config: {
        ...existingConfig,
        markdown: node.data?.markdown !== undefined ? node.data.markdown : (existingConfig.markdown || false),
        llm_guardrail: llmGuardrail,
      },
    },
  };
}

/** Execution settings as the crew API names them; models only where they apply. */
export function executionConfigFrom(settings: CrewExecutionSettings) {
  return {
    process: settings.processType,
    reasoning: settings.reasoningEnabled,
    reasoning_llm: settings.reasoningEnabled && settings.reasoningLLM ? settings.reasoningLLM : undefined,
    reasoning_config: settings.reasoningConfig,
    manager_llm: settings.processType === 'hierarchical' && settings.managerLLM ? settings.managerLLM : undefined,
  };
}

/** A new crew from the canvas the dialog was opened on. */
export function newCrewPayload(name: string, nodes: Node[], edges: Edge[], settings: CrewExecutionSettings): CrewSaveData {
  const uniqueNodes = dedupeNodes(nodes);
  return {
    name,
    agent_ids: collectEntityIds(uniqueNodes, 'agent'),
    task_ids: collectEntityIds(uniqueNodes, 'task'),
    nodes: uniqueNodes.map(prepareTaskNodeForSave),
    edges: edgesBetween(dedupeEdges(edges), uniqueNodes),
    ...executionConfigFrom(settings),
  };
}

/** An update of a saved crew; the service works out its agent and task ids. */
export function crewUpdatePayload(name: string, nodes: Node[], edges: Edge[], settings: CrewExecutionSettings): CrewSaveData {
  return {
    name,
    agent_ids: [],
    task_ids: [],
    nodes,
    edges,
    ...executionConfigFrom(settings),
  };
}

/** The message a FastAPI error body carries, or the fallback when it has none. */
function apiErrorMessage(errorData: unknown): string {
  if (typeof errorData === 'string') return errorData;
  const { detail, message } = errorData as { detail?: unknown; message?: unknown };
  if (detail && Array.isArray(detail)) return detail[0]?.msg || detail[0] || 'Validation error';
  if (detail) return detail as string;
  if (message) return message as string;
  return 'Failed to save crew';
}

/** What the dialog and the chat show when saving failed. */
export function saveErrorMessage(error: unknown): string {
  if (isAxiosError(error) && error.response?.data) return apiErrorMessage(error.response.data);
  return error instanceof Error ? error.message : 'Failed to save crew';
}
