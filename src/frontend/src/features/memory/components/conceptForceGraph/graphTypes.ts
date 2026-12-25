/** Types shared by the concept force graph's model, painters, hooks and overlays. */

export interface ConceptGraphNode {
  id: string;
  label: string;
  count: number;
  avgImportance: number;
}

export interface ConceptGraphEdge {
  source: string;
  target: string;
  weight: number;
  /** Written along the line when set (the ontology's relation names). */
  label?: string;
}

/** The words around the graph. Defaults describe memory concepts; the
 *  ontology view passes its own, since its nodes are entities, not tags. */
export interface GraphLabels {
  empty: string;
  tip: (node: ConceptGraphNode) => string;
  connected: string;
  legend: string[];
}

export interface PhysicsNode extends ConceptGraphNode {
  /** Pre-split label lines so we don't recompute every frame. */
  lines: string[];
  radius: number;
  // Mutated by force-graph
  x?: number; y?: number; vx?: number; vy?: number; fx?: number; fy?: number;
}

export interface PhysicsLink {
  source: string | PhysicsNode;
  target: string | PhysicsNode;
  weight: number;
  label?: string;
}

/** Theme colours the canvas painters read on every frame. */
export interface GraphColors {
  fills: string[];
  text: string;
  edge: string;
  focus: string;
  shadow: string;
  paper: string;
}

/**
 * Everything a painter needs besides the node/link itself. Held in a ref the
 * persistent canvas callbacks read, so the render closure never needs rebinding.
 */
export interface PaintState {
  colors: GraphColors;
  activeIds: Set<string>;
  hoveredId: string | null;
  neighbours: Map<string, Set<string>>;
  maxEdgeWeight: number;
  importanceColor: (value: number) => string;
}

// Minimal subset of the force-graph instance API we touch — keeps the module
// strongly typed without depending on the library's full generic surface.
export interface ForceGraphInstance {
  width(n: number): ForceGraphInstance;
  height(n: number): ForceGraphInstance;
  backgroundColor(c: string): ForceGraphInstance;
  nodeId(id: string): ForceGraphInstance;
  nodeVal(fn: (n: PhysicsNode) => number): ForceGraphInstance;
  nodeRelSize(n: number): ForceGraphInstance;
  nodeCanvasObject(fn: (n: PhysicsNode, ctx: CanvasRenderingContext2D, scale: number) => void): ForceGraphInstance;
  nodePointerAreaPaint(fn: (n: PhysicsNode, color: string, ctx: CanvasRenderingContext2D) => void): ForceGraphInstance;
  linkCanvasObject(fn: (l: PhysicsLink, ctx: CanvasRenderingContext2D, scale: number) => void): ForceGraphInstance;
  linkCanvasObjectMode(fn: () => 'replace' | 'before' | 'after'): ForceGraphInstance;
  onNodeClick(fn: (n: PhysicsNode) => void): ForceGraphInstance;
  onNodeHover(fn: (n: PhysicsNode | null) => void): ForceGraphInstance;
  onEngineTick(fn: () => void): ForceGraphInstance;
  onEngineStop(fn: () => void): ForceGraphInstance;
  graphData(): { nodes: PhysicsNode[]; links: PhysicsLink[] };
  graphData(data: { nodes: PhysicsNode[]; links: PhysicsLink[] }): ForceGraphInstance;
  zoom(): number;
  zoom(level: number, ms?: number): ForceGraphInstance;
  zoomToFit(ms?: number, padding?: number): ForceGraphInstance;
  d3Force(name: string): { strength?: (s: number) => unknown; distance?: (d: number) => unknown } | undefined;
  d3AlphaDecay(d: number): ForceGraphInstance;
  d3VelocityDecay(d: number): ForceGraphInstance;
  d3ReheatSimulation(): ForceGraphInstance;
  cooldownTicks(n: number): ForceGraphInstance;
  warmupTicks(n: number): ForceGraphInstance;
  minZoom(n: number): ForceGraphInstance;
  maxZoom(n: number): ForceGraphInstance;
  enableNodeDrag(b: boolean): ForceGraphInstance;
  _destructor?: () => void;
}

export type ForceGraphFactory = () => (el: HTMLElement) => ForceGraphInstance;
