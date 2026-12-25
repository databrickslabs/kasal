import type { Edge, Node } from 'reactflow';
import { normalizeEdgeColor } from '../../../../config/edgeConfig';

// Node types the crew canvas renders; flow-only nodes are left out.
const CREW_NODE_TYPES = new Set(['agentnode', 'tasknode', 'managernode']);

// Console noise React Flow's ResizeObserver produces while it measures nodes.
const SUPPRESSED_CONSOLE_FRAGMENTS = [
  'ResizeObserver loop',
  'ResizeObserver Loop',
  'ResizeObserver',
  'undelivered notifications',
];

const isCrewNode = (node: Node): boolean => {
  if (!node || typeof node !== 'object') return false;
  return CREW_NODE_TYPES.has(node.type?.toLowerCase() || '');
};

// Let React Flow measure the actual card. Old fixed wrapper heights were
// shorter than the content, so placement and fit-view underestimated it.
const withoutFixedSize = (node: Node): Node => {
  if (node.type !== 'agentNode' && node.type !== 'taskNode') return node;
  const style = { ...(node.style || {}) };
  delete style.width;
  delete style.height;
  return { ...node, style };
};

/** The crew nodes of a canvas, with agent and task cards left free to size themselves. */
export const selectCrewCanvasNodes = (nodes: Node[]): Node[] =>
  nodes.filter(isCrewNode).map(withoutFixedSize);

const edgeKey = (edge: Edge): string =>
  `${edge.source}-${edge.target}-${edge.sourceHandle || 'default'}-${edge.targetHandle || 'default'}`;

const connectsCrewNodes = (edge: Edge, crewNodeIds: Set<string>): boolean => {
  // Destructuring throws on a null entry, which empties the result as before.
  const { source, target } = edge;
  return Boolean(source && target && crewNodeIds.has(source) && crewNodeIds.has(target));
};

const withEdgeDefaults = (edge: Edge): Edge => ({
  ...edge,
  id: edge.id,
  type: edge.type || 'default',
  markerEnd: typeof edge.markerEnd === 'object'
    ? { ...edge.markerEnd, color: normalizeEdgeColor(edge.markerEnd.color) }
    : edge.markerEnd,
});

const uniqueCrewEdges = (nodes: Node[], edges: Edge[]): Edge[] => {
  const crewNodeIds = new Set(nodes.map(node => node.id));
  const edgeMap = new Map<string, Edge>();
  edges.forEach(edge => {
    if (!connectsCrewNodes(edge, crewNodeIds)) return;
    const key = edgeKey(edge);
    if (!edgeMap.has(key)) edgeMap.set(key, edge);
  });
  return Array.from(edgeMap.values());
};

/**
 * Edges between crew nodes, first occurrence of each source/target/handle
 * combination only, with a type always set and the marker colour normalised.
 * Animated and style properties are kept as workflow.ts set them.
 */
export const selectCrewCanvasEdges = (nodes: Node[], edges: Edge[]): Edge[] => {
  try {
    return uniqueCrewEdges(nodes, edges).map(withEdgeDefaults);
  } catch {
    return [];
  }
};

/** True for console errors the crew canvas swallows. */
export const isSuppressedConsoleError = (msg: unknown): boolean =>
  typeof msg === 'string' && SUPPRESSED_CONSOLE_FRAGMENTS.some(fragment => msg.includes(fragment));

/** True when a window error came from React Flow rendering. */
export const isReactFlowErrorMessage = (message: string): boolean =>
  Boolean(message) && (
    message.includes('react-flow') ||
    message.includes('ReactFlow') ||
    (message.includes('Uncaught') && message.includes('rendering'))
  );
