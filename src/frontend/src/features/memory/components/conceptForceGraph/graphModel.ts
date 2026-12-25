/** Pure data shaping for the concept force graph: sizes, edge index, link feed. */
import type { ConceptGraphEdge, ConceptGraphNode, GraphLabels, PhysicsLink, PhysicsNode } from './graphTypes';

export const DEFAULT_LABELS: GraphLabels = {
  empty: 'No concepts yet — run a crew with memory enabled.',
  tip: (node) =>
    `${node.count} ${node.count === 1 ? 'record' : 'records'} · importance ${node.avgImportance.toFixed(2)}`,
  connected: 'connected concepts',
  legend: ['size = frequency', 'color = concept', 'ring = importance', 'click = filter'],
};

// Only render edges whose weight ≥ this fraction of the maximum.
// Hides the long tail of weak co-occurrences that turns dense graphs into
// a tangled web without losing the meaningful connections.
const EDGE_DISPLAY_RATIO = 0.07;

const LABEL_FONT   = 11;
export const LABEL_LINE_H = 13;
const LABEL_PAD    = 6;
const LABEL_CHAR_W = LABEL_FONT * 0.6;

export const ZOOM_STEP = 1.3;

// djb2 — fast, decent distribution, deterministic per id.
export function hashId(id: string): number {
  let h = 5381;
  for (let i = 0; i < id.length; i++) h = ((h << 5) + h + id.charCodeAt(i)) | 0;
  return Math.abs(h);
}

export function splitLabel(label: string): string[] {
  const parts = label.split(/[_\-\s/]+/).map((p) => p.trim()).filter(Boolean);
  return parts.length ? parts : [label];
}

export function requiredRadiusForLabel(lines: string[]): number {
  const longest = lines.reduce((m, l) => Math.max(m, l.length), 0);
  const w = longest * LABEL_CHAR_W;
  const h = lines.length * LABEL_LINE_H;
  return Math.sqrt(w * w + h * h) / 2 + LABEL_PAD;
}

export interface EdgeIndex {
  displayEdges: ConceptGraphEdge[];
  neighbours: Map<string, Set<string>>;
  maxEdgeWeight: number;
}

/** Sparse edges + adjacency built from the full edge set. */
export function indexEdges(edges: ConceptGraphEdge[]): EdgeIndex {
  const maxW   = Math.max(1, ...edges.map((e) => e.weight));
  const cutoff = maxW * EDGE_DISPLAY_RATIO;
  const display = edges.filter((e) => e.weight >= cutoff);
  const nbrs    = new Map<string, Set<string>>();
  for (const e of edges) {
    if (!nbrs.has(e.source)) nbrs.set(e.source, new Set());
    if (!nbrs.has(e.target)) nbrs.set(e.target, new Set());
    nbrs.get(e.source)!.add(e.target);
    nbrs.get(e.target)!.add(e.source);
  }
  return { displayEdges: display, neighbours: nbrs, maxEdgeWeight: maxW };
}

/**
 * Build the physics node payload. We derive the radius here so canvas
 * callbacks can read it straight off the node object.
 */
export function buildPhysicsNodes(nodes: ConceptGraphNode[]): PhysicsNode[] {
  const maxCount = nodes.reduce((m, n) => Math.max(m, n.count), 1);
  return nodes.map((n) => {
    const lines  = splitLabel(n.label);
    const baseR  = 14 + Math.sqrt(n.count / maxCount) * 22;
    const radius = Math.max(baseR, requiredRadiusForLabel(lines));
    return { ...n, lines, radius };
  });
}

/**
 * Preserve positions for nodes that already exist by copying x/y/vx/vy off the
 * previous force-graph data array (force-graph mutates these). Returns true
 * when the node set itself changed, i.e. the layout needs a fresh fit.
 */
export function carryPositions(previous: PhysicsNode[], next: PhysicsNode[]): boolean {
  const prevMap = new Map(previous.map((n) => [n.id, n]));
  const changed = previous.length !== next.length || next.some(node => !prevMap.has(node.id));
  for (const n of next) {
    const p = prevMap.get(n.id);
    if (p) { n.x = p.x; n.y = p.y; n.vx = p.vx; n.vy = p.vy; }
  }
  return changed;
}

const endpointId = (end: string | PhysicsNode): string => (typeof end === 'object' ? end.id : end);

/**
 * FRESH link objects with string-id endpoints. force-graph MUTATES a link's
 * source/target from id to the resolved node object — so a reused link array
 * on a later feed still points at the PREVIOUS feed's node objects, whose
 * positions never advance again: the nodes sail on while their edges stay
 * frozen mid-air (the "disconnected graph" bug when a host re-renders with
 * stable edges but fresh nodes).
 */
export function freshLinks(edges: ReadonlyArray<ConceptGraphEdge | PhysicsLink>): PhysicsLink[] {
  return edges.map((e) => ({
    source: endpointId(e.source),
    target: endpointId(e.target),
    weight: e.weight,
    label: e.label,
  }));
}
