/**
 * The selected session canvas, and the flow canvas's nodes and edges, which
 * live on it (persisted per canvas) rather than in the crew flow manager.
 */
import { useCallback, useMemo, useState } from 'react';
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

/** The ids selected after these changes, or the same set when none changes that. */
const selectedAfter = (changes: (NodeChange | EdgeChange)[], selected: ReadonlySet<string>): ReadonlySet<string> => {
  const next = new Set(selected);
  for (const change of changes) {
    if (change.type === 'position' || change.type === 'dimensions') continue;
    const id = 'item' in change ? change.item.id : change.id;
    const isSelected = 'item' in change ? change.item.selected : change.type === 'select' && change.selected;
    if (isSelected) next.add(id);
    else next.delete(id);
  }
  return next.size === selected.size && [...next].every(id => selected.has(id)) ? selected : next;
};

/**
 * What is selected on the flow canvas. It is kept here because it is not part of
 * the flow: the session store is saved on every change, so it ignores selection.
 */
const useSelection = <T extends Node | Edge>(items: T[]) => {
  const [selected, setSelected] = useState<ReadonlySet<string>>(() => new Set());
  const withSelection = useMemo(
    () => items.map(item => (Boolean(item.selected) === selected.has(item.id) ? item : { ...item, selected: selected.has(item.id) })),
    [items, selected],
  );
  const track = useCallback((changes: (NodeChange | EdgeChange)[]) => setSelected(ids => selectedAfter(changes, ids)), []);
  return [withSelection, track] as const;
};

export const useFlowCanvasState = ({ activeCanvas, getActiveCanvas, updateCanvasFlowNodes, updateCanvasFlowEdges }: ActiveCanvasState) => {
  // CRITICAL: Flow Canvas state from tab manager (persisted per tab)
  const savedNodes = useMemo(() => activeCanvas?.flowNodes || [], [activeCanvas?.flowNodes]);
  const savedEdges = useMemo(() => activeCanvas?.flowEdges || [], [activeCanvas?.flowEdges]);
  const [flowNodes, trackNodes] = useSelection(savedNodes);
  const [flowEdges, trackEdges] = useSelection(savedEdges);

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
    trackNodes(changes);
    setFlowNodes(nds => applyNodeChanges(changes, nds));
  }, [setFlowNodes, trackNodes]);

  const onFlowEdgesChange = useCallback((changes: EdgeChange[]) => {
    trackEdges(changes);
    setFlowEdges(eds => applyEdgeChanges(changes, eds));
  }, [setFlowEdges, trackEdges]);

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
