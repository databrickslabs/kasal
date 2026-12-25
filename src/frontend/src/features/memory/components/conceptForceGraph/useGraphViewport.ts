/** Viewport ownership for the concept graph: auto-fit, zoom controls, fullscreen. */
import {
  useCallback, useEffect, useRef, useState,
  type Dispatch, type MutableRefObject, type RefObject, type SetStateAction,
} from 'react';
import { ZOOM_STEP } from './graphModel';
import type { ForceGraphInstance } from './graphTypes';

export interface AutoFit {
  /** Fit on the next engine tick (a fresh layout). */
  initialFitRef: MutableRefObject<boolean>;
  /** Fit once more when the simulation settles. */
  settleFitRef: MutableRefObject<boolean>;
  fitGraph: (duration?: number) => void;
}

export interface GraphViewport extends AutoFit {
  zoomIn: () => void;
  zoomOut: () => void;
  resetView: () => void;
}

export function useGraphViewport(
  graphRef: MutableRefObject<ForceGraphInstance | null>,
  containerRef: RefObject<HTMLDivElement | null>,
): GraphViewport {
  const initialFitRef = useRef(true);
  const settleFitRef = useRef(true);
  const fitGraph = useCallback((duration = 0) => {
    const graph = graphRef.current;
    const bounds = containerRef.current?.getBoundingClientRect();
    if (!graph || !bounds || bounds.width < 1 || bounds.height < 1) return;
    const positioned = graph.graphData().nodes;
    if (!positioned.length || positioned.some(node => !Number.isFinite(node.x) || !Number.isFinite(node.y))) return;
    graph.zoomToFit(duration, Math.min(56, bounds.width / 5, bounds.height / 5));
  }, [graphRef, containerRef]);

  // A user's own zoom or fit takes the viewport over from the auto-fit.
  const zoomIn  = useCallback(() => {
    initialFitRef.current = false; settleFitRef.current = false;
    const g = graphRef.current;
    if (g) g.zoom(g.zoom() * ZOOM_STEP, 200);
  }, [graphRef]);
  const zoomOut = useCallback(() => {
    initialFitRef.current = false; settleFitRef.current = false;
    const g = graphRef.current;
    if (g) g.zoom(g.zoom() / ZOOM_STEP, 200);
  }, [graphRef]);
  const resetView = useCallback(() => {
    initialFitRef.current = false; settleFitRef.current = false;
    fitGraph(250);
  }, [fitGraph]);

  return { initialFitRef, settleFitRef, fitGraph, zoomIn, zoomOut, resetView };
}

/** Fullscreen flag; while on, Escape leaves it and the page stops scrolling. */
export function useFullscreen(): [boolean, Dispatch<SetStateAction<boolean>>] {
  const [isFullscreen, setIsFullscreen] = useState(false);
  useEffect(() => {
    if (!isFullscreen) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') setIsFullscreen(false); };
    window.addEventListener('keydown', onKey);
    const prev = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => { window.removeEventListener('keydown', onKey); document.body.style.overflow = prev; };
  }, [isFullscreen]);
  return [isFullscreen, setIsFullscreen];
}
