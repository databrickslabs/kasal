/** What the canvas paints with, and when it must repaint. */
import { useEffect, useRef, type MutableRefObject } from 'react';
import { alpha, type Theme } from '@mui/material/styles';
import { kasalNodePalette } from '../../../../theme/kasalSurfaces';
import { drawNode } from './graphPainters';
import type { ForceGraphInstance, PaintState } from './graphTypes';

export interface PaintInputs {
  theme: Theme;
  activeIds: Set<string>;
  hoveredId: string | null;
  neighbours: Map<string, Set<string>>;
  maxEdgeWeight: number;
  importanceColor: (value: number) => string;
}

/**
 * The PaintState ref the persistent canvas callbacks read. Kept current via
 * effects so the render closure never needs rebinding; changing the theme
 * repaints the graph without resetting node positions or pins.
 */
export function useGraphPaintState(inputs: PaintInputs): MutableRefObject<PaintState> {
  const { theme, activeIds, hoveredId, neighbours, maxEdgeWeight, importanceColor } = inputs;
  const dark = theme.palette.mode === 'dark';
  const agentPalette = kasalNodePalette(dark, 'agent');
  const taskPalette = kasalNodePalette(dark, 'task');
  const paintRef = useRef<PaintState>({
    colors: { fills: [], text: '', edge: '', focus: '', shadow: '', paper: '' },
    activeIds,
    hoveredId: null,
    neighbours: new Map(),
    maxEdgeWeight: 1,
    importanceColor,
  });

  useEffect(() => {
    paintRef.current.colors = {
      fills: [agentPalette.surface, taskPalette.surface, agentPalette.badge, taskPalette.badge],
      text: theme.palette.text.primary, edge: theme.palette.text.secondary,
      focus: taskPalette.accent, shadow: alpha(theme.palette.common.black, dark ? 0.22 : 0.08),
      paper: theme.palette.background.paper,
    };
  }, [theme, agentPalette.surface, agentPalette.badge, taskPalette.surface, taskPalette.badge, taskPalette.accent, dark]);

  useEffect(() => {
    Object.assign(paintRef.current, { activeIds, hoveredId, neighbours, maxEdgeWeight, importanceColor });
  }, [activeIds, hoveredId, neighbours, maxEdgeWeight, importanceColor]);

  return paintRef;
}

/**
 * Force-graph pauses redraws once the simulation settles (autoPauseRedraw),
 * and hovering, pinning or a theme switch do not wake it. Rebinding the node
 * painter flags a redraw — one fresh frame — without reheating physics, so the
 * hover dim, the pinned ring and the theme colours show on a settled graph.
 */
export function useCanvasRepaint(
  graphRef: MutableRefObject<ForceGraphInstance | null>,
  paintRef: MutableRefObject<PaintState>,
  inputs: Pick<PaintInputs, 'theme' | 'activeIds' | 'hoveredId' | 'importanceColor'>,
): void {
  const { theme, activeIds, hoveredId, importanceColor } = inputs;
  useEffect(() => {
    graphRef.current?.nodeCanvasObject((node, ctx, scale) => drawNode(node, ctx, scale, paintRef.current));
  }, [graphRef, paintRef, theme, activeIds, hoveredId, importanceColor]);
}
