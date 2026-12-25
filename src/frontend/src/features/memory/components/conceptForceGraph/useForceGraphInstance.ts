/** The force-graph instance: created once per mount, then fed fresh data. */
import { useEffect, type MutableRefObject, type RefObject } from 'react';
import ForceGraph2D from 'force-graph';
import { carryPositions, freshLinks } from './graphModel';
import { drawLink, drawNode, paintNodeHit } from './graphPainters';
import type {
  ConceptGraphEdge, ForceGraphFactory, ForceGraphInstance, PaintState, PhysicsNode,
} from './graphTypes';
import type { AutoFit } from './useGraphViewport';

export interface ForceGraphWiring {
  containerRef: RefObject<HTMLDivElement | null>;
  graphRef: MutableRefObject<ForceGraphInstance | null>;
  paintRef: MutableRefObject<PaintState>;
  /** Click handler is mutable — kept behind a ref so the init stays one-shot. */
  onToggleNodeRef: MutableRefObject<(id: string) => void>;
  setHoveredId: (id: string | null) => void;
  autoFit: AutoFit;
}

/** Bind painters, interaction callbacks and simulation settings. */
function configureGraph(g: ForceGraphInstance, wiring: ForceGraphWiring): void {
  const { paintRef, onToggleNodeRef, setHoveredId } = wiring;
  const { initialFitRef, settleFitRef, fitGraph } = wiring.autoFit;
  g.backgroundColor('rgba(0,0,0,0)')
    .nodeId('id')
    .nodeRelSize(1)
    .nodeVal((n: PhysicsNode) => n.radius * n.radius)
    .nodeCanvasObject((n, ctx, scale) => drawNode(n, ctx, scale, paintRef.current))
    .nodePointerAreaPaint(paintNodeHit)
    .linkCanvasObject((l, ctx, scale) => drawLink(l, ctx, scale, paintRef.current))
    .linkCanvasObjectMode(() => 'replace')
    .onNodeClick((n: PhysicsNode) => onToggleNodeRef.current(n.id))
    .onNodeHover((n) => setHoveredId(n?.id ?? null))
    .onEngineTick(() => {
      if (!initialFitRef.current) return;
      fitGraph();
      initialFitRef.current = false;
    })
    .onEngineStop(() => {
      if (settleFitRef.current) fitGraph(250);
      settleFitRef.current = false;
    })
    .minZoom(0.001)
    .maxZoom(6)
    .enableNodeDrag(true)
    .d3AlphaDecay(0.035)
    .d3VelocityDecay(0.55)
    .warmupTicks(60)
    .cooldownTicks(180);

  // Physics tuning to match the previous look: medium repulsion, springy
  // edges with a comfortable rest length, gentle centring.
  const charge = g.d3Force('charge');
  if (charge?.strength) charge.strength(-380);
  const link = g.d3Force('link');
  if (link?.distance) link.distance(140);
  const centre = g.d3Force('center');
  if (centre?.strength) centre.strength(0.04);
}

/** Keep the canvas sized to its container; returns the teardown. */
function keepCanvasSized(container: HTMLElement, g: ForceGraphInstance, fitGraph: () => void): () => void {
  let resizeFrame = 0;
  let previousWidth = 0;
  let previousHeight = 0;
  const sync = () => {
    const r = container.getBoundingClientRect();
    if (r.width < 1 || r.height < 1 || (r.width === previousWidth && r.height === previousHeight)) return;
    previousWidth = r.width; previousHeight = r.height;
    g.width(r.width).height(r.height);
    cancelAnimationFrame(resizeFrame);
    resizeFrame = requestAnimationFrame(() => fitGraph());
  };
  sync();
  const ro = new ResizeObserver(sync);
  ro.observe(container);
  return () => {
    ro.disconnect();
    cancelAnimationFrame(resizeFrame);
  };
}

/**
 * Native pan/zoom/drag takes ownership of the viewport. A delayed layout
 * completion must not undo a user's adjustment. Returns the teardown.
 */
function yieldViewportOnInteraction(container: HTMLElement, autoFit: AutoFit): () => void {
  const takeControl = () => { autoFit.initialFitRef.current = false; autoFit.settleFitRef.current = false; };
  container.addEventListener('pointerdown', takeControl);
  container.addEventListener('wheel', takeControl, { passive: true });
  return () => {
    container.removeEventListener('pointerdown', takeControl);
    container.removeEventListener('wheel', takeControl);
  };
}

/** Initialise force-graph once, on the always-mounted canvas container. */
export function useForceGraphInstance(wiring: ForceGraphWiring): void {
  const { containerRef, graphRef, paintRef, onToggleNodeRef, setHoveredId, autoFit } = wiring;
  const { initialFitRef, settleFitRef, fitGraph } = autoFit;
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const Factory = ForceGraph2D as unknown as ForceGraphFactory;
    const g       = Factory()(container);
    graphRef.current = g;
    const fit: AutoFit = { initialFitRef, settleFitRef, fitGraph };
    configureGraph(g, { containerRef, graphRef, paintRef, onToggleNodeRef, setHoveredId, autoFit: fit });
    const stopSizing = keepCanvasSized(container, g, fitGraph);
    const stopYielding = yieldViewportOnInteraction(container, fit);

    return () => {
      stopSizing();
      stopYielding();
      g._destructor?.();
      graphRef.current = null;
    };
  }, [containerRef, graphRef, paintRef, onToggleNodeRef, setHoveredId, initialFitRef, settleFitRef, fitGraph]);
}

/**
 * Feed the current nodes and edges, keeping the positions of nodes that
 * survive and asking for a fresh fit when the node set changed.
 */
export function useGraphDataFeed(
  graphRef: MutableRefObject<ForceGraphInstance | null>,
  physicsNodes: PhysicsNode[],
  displayEdges: ConceptGraphEdge[],
  autoFit: AutoFit,
): void {
  const { initialFitRef, settleFitRef } = autoFit;
  useEffect(() => {
    const g = graphRef.current;
    if (!g) return;
    if (carryPositions(g.graphData().nodes, physicsNodes)) {
      initialFitRef.current = true;
      settleFitRef.current = true;
    }
    g.graphData({ nodes: physicsNodes, links: freshLinks(displayEdges) });
  }, [graphRef, physicsNodes, displayEdges, initialFitRef, settleFitRef]);
}
