/**
 * Force-directed concept graph for memory categories.
 *
 * Built on `force-graph` (vasturiano) — canvas rendering, d3-force physics,
 * native pan/zoom/drag. We keep MUI overlays for the legend, zoom controls,
 * fullscreen toggle and the hover tooltip so the component blends with the
 * rest of the Memory Browser.
 *
 * Visuals follow the same warm and sage surfaces as builder nodes:
 *  - Subtle concept colours with theme-aware labels
 *  - Sparse edge set (top weights only) so dense graphs stay readable
 *  - Dashed selection ring for pinned/active concepts
 *  - Hover dim with neighbour-highlight
 *
 * The pieces live in ./conceptForceGraph: the data model (graphModel), the
 * canvas painters (graphPainters), the instance/paint/viewport hooks and the
 * MUI overlays. This component is the wiring between them.
 */

import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Box } from '@mui/material';
import { useTheme } from '@mui/material/styles';
import { buildPhysicsNodes, DEFAULT_LABELS, indexEdges } from './conceptForceGraph/graphModel';
import type {
  ConceptGraphEdge, ConceptGraphNode, ForceGraphInstance, GraphLabels,
} from './conceptForceGraph/graphTypes';
import { useCanvasRepaint, useGraphPaintState } from './conceptForceGraph/useGraphPaint';
import { useForceGraphInstance, useGraphDataFeed } from './conceptForceGraph/useForceGraphInstance';
import { useFullscreen, useGraphViewport } from './conceptForceGraph/useGraphViewport';
import {
  GraphControls, GraphEmptyOverlay, GraphFrame, GraphLegend, GraphTooltip,
} from './conceptForceGraph/GraphOverlays';

export type { ConceptGraphEdge, ConceptGraphNode, GraphLabels } from './conceptForceGraph/graphTypes';

interface Props {
  nodes: ConceptGraphNode[];
  edges: ConceptGraphEdge[];
  activeIds: Set<string>;
  onToggleNode: (id: string) => void;
  importanceColor: (value: number) => string;
  height?: number;
  labels?: GraphLabels;
}

export const ConceptForceGraph: React.FC<Props> = ({
  nodes,
  edges,
  activeIds,
  onToggleNode,
  importanceColor,
  height = 520,
  labels = DEFAULT_LABELS,
}) => {
  const theme = useTheme();
  const containerRef = useRef<HTMLDivElement | null>(null);
  const graphRef     = useRef<ForceGraphInstance | null>(null);
  const viewport = useGraphViewport(graphRef, containerRef);
  const [hoveredId, setHoveredId] = useState<string | null>(null);

  const { displayEdges, neighbours, maxEdgeWeight } = useMemo(() => indexEdges(edges), [edges]);
  const physicsNodes = useMemo(() => buildPhysicsNodes(nodes), [nodes]);
  const paintRef = useGraphPaintState({ theme, activeIds, hoveredId, neighbours, maxEdgeWeight, importanceColor });

  const onToggleNodeRef = useRef(onToggleNode);
  useForceGraphInstance({ containerRef, graphRef, paintRef, onToggleNodeRef, setHoveredId, autoFit: viewport });
  useEffect(() => { onToggleNodeRef.current = onToggleNode; }, [onToggleNode]);
  useGraphDataFeed(graphRef, physicsNodes, displayEdges, viewport);
  useCanvasRepaint(graphRef, paintRef, { theme, activeIds, hoveredId, importanceColor });
  const [isFullscreen, setIsFullscreen] = useFullscreen();

  // NOTE: the canvas container is ALWAYS rendered (even with no nodes) so the
  // one-shot init effect can attach to it. Early-returning a placeholder when
  // nodes are momentarily empty (e.g. while records load) left the container
  // unmounted, so the graph never initialised until it was remounted by a tab
  // switch. The empty state is now an overlay instead.
  const tipNode     = hoveredId ? physicsNodes.find((n) => n.id === hoveredId) : null;
  const tipNbrCount = hoveredId ? neighbours.get(hoveredId)?.size ?? 0 : 0;

  return (
    <GraphFrame fullscreen={isFullscreen} height={height}>
      <Box ref={containerRef} sx={{ width: '100%', height: '100%', cursor: 'grab' }} />
      {!nodes.length && <GraphEmptyOverlay message={labels.empty} />}
      {tipNode && <GraphTooltip node={tipNode} connectedCount={tipNbrCount} labels={labels} />}
      <GraphLegend items={labels.legend} />
      <GraphControls
        isFullscreen={isFullscreen}
        onZoomIn={viewport.zoomIn}
        onZoomOut={viewport.zoomOut}
        onFit={viewport.resetView}
        onFullscreenChange={setIsFullscreen}
      />
    </GraphFrame>
  );
};

export default ConceptForceGraph;
