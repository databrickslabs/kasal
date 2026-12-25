/**
 * The selected session canvas, and the flow canvas's nodes and edges, which
 * live on it (persisted per canvas) rather than in the crew flow manager.
 */
import { useCallback, useMemo } from 'react';
import { useShallow } from 'zustand/react/shallow';
import {
  applyEdgeChanges,
  applyNodeChanges,
  type Connection,
  type Edge,
  type EdgeChange,
  type Node,
  type NodeChange,
} from 'reactflow';
import { useBuilderCanvasStore } from '../../../sessions/builderCanvasStore';
import { mergedConvergentEdges, newFlowEdge } from '../workflowDesignerModel';

export const useActiveCanvas = () => {
  // Canvas state belongs to the selected shared session.
  const actions = useBuilderCanvasStore(useShallow(state => ({
    getActiveCanvas: state.getActiveCanvas,
    updateCanvasExecutionStatus: state.updateCanvasExecutionStatus,
    updateCanvasFlowNodes: state.updateCanvasFlowNodes,
    updateCanvasFlowEdges: state.updateCanvasFlowEdges,
  })));
  // Subscribe to the active canvas itself (a stable reference until it
  // changes) so render-time reads stay reactive without the whole store.
  const activeCanvas = useBuilderCanvasStore(state => state.getActiveCanvas());
  return { ...actions, activeCanvas };
};

export type ActiveCanvasState = ReturnType<typeof useActiveCanvas>;

type Updater<T> = T[] | ((prev: T[]) => T[]);

const resolve = <T,>(valueOrUpdater: Updater<T>, previous: T[] | undefined): T[] =>
  typeof valueOrUpdater === 'function' ? valueOrUpdater(previous || []) : valueOrUpdater;

export const useFlowCanvasState = ({ activeCanvas, getActiveCanvas, updateCanvasFlowNodes, updateCanvasFlowEdges }: ActiveCanvasState) => {
  // CRITICAL: Flow Canvas state from tab manager (persisted per tab)
  const flowNodes = activeCanvas?.flowNodes || [];
  const flowEdges = useMemo(() => activeCanvas?.flowEdges || [], [activeCanvas?.flowEdges]);

  // Wrappers to update flow nodes/edges in the tab manager
  const setFlowNodes = useCallback((nodesOrUpdater: Updater<Node>) => {
    const tab = getActiveCanvas();
    if (!tab) return;
    updateCanvasFlowNodes(tab.id, resolve(nodesOrUpdater, tab.flowNodes));
  }, [getActiveCanvas, updateCanvasFlowNodes]);

  const setFlowEdges = useCallback((edgesOrUpdater: Updater<Edge>) => {
    const tab = getActiveCanvas();
    if (!tab) return;
    updateCanvasFlowEdges(tab.id, resolve(edgesOrUpdater, tab.flowEdges));
  }, [getActiveCanvas, updateCanvasFlowEdges]);

  // Flow canvas change handlers
  const onFlowNodesChange = useCallback((changes: NodeChange[]) => {
    setFlowNodes(nds => applyNodeChanges(changes, nds));
  }, [setFlowNodes]);

  const onFlowEdgesChange = useCallback((changes: EdgeChange[]) => {
    setFlowEdges(eds => applyEdgeChanges(changes, eds));
  }, [setFlowEdges]);

  const onFlowConnect = useCallback((connection: Connection) => {
    if (!connection.source || !connection.target) return;

    // Find existing edges to the same target (convergent edges)
    if (flowEdges.some(e => e.target === connection.target)) {
      // Multiple edges converging to same target - merge them visually
      setFlowEdges(mergedConvergentEdges(flowEdges, connection));
    } else {
      // No existing edges to this target, create a normal edge
      const edge = newFlowEdge(connection);
      setFlowEdges(eds => [...eds, edge]);
    }
  }, [flowEdges, setFlowEdges]);

  return { flowNodes, flowEdges, setFlowNodes, setFlowEdges, onFlowNodesChange, onFlowEdgesChange, onFlowConnect };
};

export type FlowCanvasState = ReturnType<typeof useFlowCanvasState>;
