/**
 * Pure builders for the bodies FlowService sends, shared by `saveFlow` and
 * `updateFlow` (which used to carry two copies of every one of them).
 */
import type { Edge, Node } from 'reactflow';
import type {
  Action,
  FlowConfiguration,
  Listener,
  StartingPoint,
} from '../../types/workflow/flow';
import type { CrewTask } from '../../types/workflow/crewPlan';

/** Called once per normalised item; `saveFlow` uses it for its debug trace. */
export type FlowItemTrace = (message: string, value: unknown) => void;

const noTrace: FlowItemTrace = () => undefined;

/**
 * A 32-character id without dashes, put back into the 8-4-4-4-12 UUID form the
 * backend routes expect. Anything else is returned unchanged.
 */
export function formatFlowId(id: string): string {
  if (!id || id.includes('-') || id.length < 32) return id;
  return [
    id.substring(0, 8),
    id.substring(8, 12),
    id.substring(12, 16),
    id.substring(16, 20),
    id.substring(20),
  ].join('-');
}

/** Copy a response's `flow_config` to `flowConfig`, the name the UI reads. */
export function adoptFlowConfig<T extends { flow_config?: unknown; flowConfig?: unknown }>(flow: T): T {
  if (flow.flow_config) flow.flowConfig = flow.flow_config;
  return flow;
}

/**
 * `adoptFlowConfig`, and stamp the config onto every node that has data, so
 * a node rendered alone can still reach its flow's config.
 */
export function adoptFlowConfigOnNodes<
  T extends { flow_config?: unknown; flowConfig?: unknown; nodes?: unknown },
>(flow: T): T {
  if (!flow.flow_config) return flow;
  adoptFlowConfig(flow);
  if (Array.isArray(flow.nodes)) {
    flow.nodes = flow.nodes.map((node: Node) =>
      node.data ? { ...node, data: { ...node.data, flowConfig: flow.flowConfig } } : node,
    );
  }
  return flow;
}

const defaultListenerState = (): Listener['state'] => ({
  stateType: 'unstructured',
  stateDefinition: '',
  stateData: {},
});

function normaliseListenerTask(task: CrewTask) {
  return {
    id: task.id,
    name: task.name,
    agent_id: task.agent_id,
    description: task.description || '',
    expected_output: task.expected_output || '',
    tools: task.tools || [],
    context: task.context || [],
    markdown: Boolean(task.markdown || false),
  };
}

function routerConfigOf(listener: Listener) {
  if (listener.conditionType !== 'ROUTER' || !listener.routerConfig) return {};
  return {
    routerConfig: {
      defaultRoute: listener.routerConfig.defaultRoute,
      routes: listener.routerConfig.routes.map(route => ({
        name: route.name,
        condition: route.condition,
        taskIds: route.taskIds,
      })),
    },
  };
}

function normaliseListener(listener: Listener) {
  return {
    id: listener.id,
    name: listener.name,
    crewId: listener.crewId,
    crewName: listener.crewName,
    listenToTaskIds: listener.listenToTaskIds || [],
    listenToTaskNames: listener.listenToTaskNames || [],
    tasks: (listener.tasks || []).map(normaliseListenerTask),
    state: listener.state || defaultListenerState(),
    conditionType: listener.conditionType || 'NONE',
    ...routerConfigOf(listener),
  };
}

function normaliseAction(action: Action) {
  return {
    id: action.id,
    crewId: action.crewId,
    crewName: action.crewName,
    taskId: action.taskId,
    taskName: action.taskName,
  };
}

function normaliseStartingPoint(point: StartingPoint) {
  return {
    crewId: point.crewId,
    crewName: point.crewName,
    taskId: point.taskId,
    taskName: point.taskName,
    isStartPoint: true,
  };
}

/**
 * The stored `flow_config` for a builder config.
 *
 * Spread FIRST, then normalise. This used to list the keys it kept — id,
 * name, type, listeners, actions, startingPoints — which silently dropped every
 * other key the builder produces: `routers` (so a saved flow lost its routing
 * entirely), `persistence`, and the `state` declaration. It went unnoticed
 * because the chat path and JobExecutionService REBUILD flow_config from nodes
 * and edges before every run, so the loss only showed up in what was stored.
 *
 * An allow-list here is a standing trap: every field added to
 * FlowConfiguration has to be remembered in two more places, and forgetting is
 * silent.
 */
export function normaliseFlowConfig(
  config: FlowConfiguration,
  flowName: string,
  trace: FlowItemTrace = noTrace,
) {
  return {
    ...config,
    id: config.id || `flow-${Date.now()}`,
    name: config.name || flowName,
    type: config.type || 'default',
    listeners: (config.listeners || []).map(listener => {
      trace('Processing listener:', listener.name);
      return normaliseListener(listener);
    }),
    actions: (config.actions || []).map(action => {
      trace('Processing action:', action.id);
      return normaliseAction(action);
    }),
    startingPoints: (config.startingPoints || [])
      .filter(sp => sp.isStartPoint)
      .map(point => {
        trace('Processing starting point:', point.taskName);
        return normaliseStartingPoint(point);
      }),
  };
}

/** The config a new flow gets when the builder sent none. */
export function emptyFlowConfig(flowName: string) {
  return {
    id: `flow-${Date.now()}`,
    name: flowName,
    type: 'default',
    listeners: [],
    actions: [],
    startingPoints: [],
  };
}

/**
 * A node as stored. CRITICAL: preserve ALL node properties to maintain visual
 * state and custom data (allTasks, selectedTasks, order, flowConfig, …).
 */
export function normaliseFlowNode(node: Node) {
  return {
    id: node.id,
    type: node.type,
    position: node.position || { x: 0, y: 0 },
    ...(node.width !== undefined && { width: node.width }),
    ...(node.height !== undefined && { height: node.height }),
    ...(node.style && { style: node.style }),
    ...(node.className && { className: node.className }),
    ...(node.dragging !== undefined && { dragging: node.dragging }),
    data: {
      ...node.data,
      label: node.data?.label || node.id,
    },
  };
}

/**
 * An edge as stored, keeping its style and ALL of its data (configured,
 * listenToTaskIds, targetTaskIds, logicType, routerConfig, …).
 */
export function normaliseFlowEdge(edge: Edge) {
  return {
    id: edge.id,
    source: edge.source,
    target: edge.target,
    type: edge.type || 'default',
    ...(edge.style && { style: edge.style }),
    ...(edge.animated !== undefined && { animated: edge.animated }),
    ...(edge.label && { label: edge.label }),
    ...(edge.labelStyle && { labelStyle: edge.labelStyle }),
    ...(edge.labelBgStyle && { labelBgStyle: edge.labelBgStyle }),
    ...(edge.className && { className: edge.className }),
    data: edge.data || {},
    sourceHandle: edge.sourceHandle,
    targetHandle: edge.targetHandle,
  };
}

/** `nodes.map(normaliseFlowNode)`, tracing each node. */
export function normaliseFlowNodes(nodes: Node[], trace: FlowItemTrace = noTrace) {
  return nodes.map(node => {
    trace('Processing node:', node.id);
    return normaliseFlowNode(node);
  });
}

/** `edges.map(normaliseFlowEdge)`, tracing each edge. */
export function normaliseFlowEdges(edges: Edge[], trace: FlowItemTrace = noTrace) {
  return edges.map(edge => {
    trace('Processing edge:', edge.id);
    return normaliseFlowEdge(edge);
  });
}

export interface ErrorWithResponse {
  response?: { status?: number; statusText?: string; data?: unknown };
}

/** Whether a thrown value carries an HTTP `response` (an axios error does). */
export function hasResponse(error: unknown): error is ErrorWithResponse {
  return Boolean(error) && typeof error === 'object' && 'response' in (error as object);
}

/** The message a failed request carries in `response.data.detail`, if any. */
export function responseDetail(error: unknown): string | undefined {
  if (!hasResponse(error)) return undefined;
  const data = error.response?.data;
  if (!data || typeof data !== 'object' || !('detail' in data)) return undefined;
  return (data as { detail?: string }).detail;
}
