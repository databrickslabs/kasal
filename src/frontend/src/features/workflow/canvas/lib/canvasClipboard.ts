import type { Edge, Node } from 'reactflow';
import { copyCrewRows } from './copyCrewRows';

export type CanvasKind = 'crew' | 'flow';

export interface CanvasClip {
  kind: CanvasKind;
  /** The teamspace it was copied in: its agents and crews exist only there. */
  groupId: string | undefined;
  nodes: Node[];
  edges: Edge[];
}

/** What each canvas can copy. The manager node belongs to the crew's process. */
const COPIED_TYPES: Record<CanvasKind, string[]> = {
  crew: ['agentNode', 'taskNode'],
  flow: ['crewNode'],
};

/** How far each paste lands from the one before it. */
const PASTE_OFFSET = 40;

/** The selected nodes and the edges between them, or null when none can be copied. */
export function copySelection(kind: CanvasKind, groupId: string | undefined, nodes: Node[], edges: Edge[]): CanvasClip | null {
  const copied = nodes.filter(node => node.selected && COPIED_TYPES[kind].includes(node.type ?? ''));
  if (copied.length === 0) return null;
  const ids = new Set(copied.map(node => node.id));
  return { kind, groupId, nodes: copied, edges: edges.filter(edge => ids.has(edge.source) && ids.has(edge.target)) };
}

/** A crew node points at the saved crew it runs, so its copy only needs its own id. */
function copyCrewNodes(nodes: Node[], canvasNodes: Node[]): Map<string, Node> {
  const orders = canvasNodes.map(node => Number(node.data?.order) || 0);
  const nextOrder = Math.max(0, ...orders) + 1;
  const stamp = Date.now();
  return new Map(nodes.map((node, index) => [node.id, {
    ...node,
    id: `crew-${node.data.crewId}-${stamp}-${index}`,
    data: { ...node.data, order: nextOrder + index },
  }]));
}

/**
 * Edges between the copies. Several edges into one node are drawn as a group whose
 * size and last member are on each edge, so both are set again for the edges copied.
 */
function copyEdges(edges: Edge[], copies: Map<string, Node>): Edge[] {
  return edges.map(edge => {
    const source = copies.get(edge.source)!.id;
    const target = copies.get(edge.target)!.id;
    const copy = { ...edge, id: `${source}-${target}`, source, target, selected: false };
    if (!edge.data?.isMerged) return copy;
    const group = edges.filter(other => other.target === edge.target);
    const merged = group.length > 1;
    return {
      ...copy,
      data: {
        ...edge.data,
        isMerged: merged,
        mergeGroupId: merged ? `merge-group-${target}` : undefined,
        mergeGroupSize: merged ? group.length : undefined,
        isLastInGroup: merged ? edge === group[group.length - 1] : undefined,
      },
    };
  });
}

/**
 * Copies of the clip's nodes and edges, ready to add to a canvas.
 *
 * An agent or task node is a view of a saved row, so its copy gets a row of its
 * own: with a shared row, editing the copy would change the original.
 */
export async function pasteClip(clip: CanvasClip, canvasNodes: Node[], timesPasted: number): Promise<{ nodes: Node[]; edges: Edge[] }> {
  const copies = clip.kind === 'crew'
    ? await copyCrewRows(clip.nodes)
    : copyCrewNodes(clip.nodes, canvasNodes);
  const shift = PASTE_OFFSET * timesPasted;
  const nodes = [...copies.values()].map(node => ({
    ...node,
    position: { x: node.position.x + shift, y: node.position.y + shift },
    positionAbsolute: undefined,
    selected: true,
    dragging: false,
  }));
  return { nodes, edges: copyEdges(clip.edges, copies) };
}
