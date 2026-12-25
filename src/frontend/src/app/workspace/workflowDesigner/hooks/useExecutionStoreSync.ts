/**
 * Keeps the crew execution store's nodes and edges on the visible canvas:
 * the crew canvas (agentNode/taskNode) or the flow canvas (crewNode), which
 * is what lets a flow run at all.
 *
 * Each sync compares id lists rather than arrays, so a re-render with the
 * same nodes does not loop through the store (notably during node deletion).
 */
import React, { useEffect, useRef } from 'react';
import type { Edge, Node } from 'reactflow';
import { idsKey } from '../workflowDesignerModel';

const useSyncByIds = <T extends { id: string }>(
  active: boolean,
  items: T[],
  setter: (items: T[]) => void,
  prevIdsRef: React.MutableRefObject<string>,
  logLabel?: string,
) => {
  useEffect(() => {
    if (!active) return;
    const currentIds = idsKey(items);
    if (currentIds === prevIdsRef.current) return;
    if (logLabel) {
      console.log(`[WorkflowDesigner] Syncing ${logLabel} to execution store:`, items.length);
    }
    setter(items);
    prevIdsRef.current = currentIds;
  }, [items, setter, active, prevIdsRef, logLabel]);
};

interface ExecutionStoreSyncArgs {
  areFlowsVisible: boolean;
  nodes: Node[];
  edges: Edge[];
  flowNodes: Node[];
  flowEdges: Edge[];
  setCrewExecutionNodes: (nodes: Node[]) => void;
  setCrewExecutionEdges: (edges: Edge[]) => void;
}

export const useExecutionStoreSync = ({
  areFlowsVisible, nodes, edges, flowNodes, flowEdges, setCrewExecutionNodes, setCrewExecutionEdges,
}: ExecutionStoreSyncArgs) => {
  // Track previous ids to prevent infinite loop during sync
  const prevFlowNodeIdsRef = useRef<string>('');
  const prevFlowEdgeIdsRef = useRef<string>('');
  const prevCrewNodeIdsRef = useRef<string>('');
  const prevCrewEdgeIdsRef = useRef<string>('');

  // Reset sync refs when switching canvases so the sync effects
  // detect "new" nodes when switching back and re-sync to the store
  useEffect(() => {
    if (areFlowsVisible) {
      prevCrewNodeIdsRef.current = '';
      prevCrewEdgeIdsRef.current = '';
    } else {
      prevFlowNodeIdsRef.current = '';
      prevFlowEdgeIdsRef.current = '';
    }
  }, [areFlowsVisible]);

  useSyncByIds(!areFlowsVisible, nodes, setCrewExecutionNodes, prevCrewNodeIdsRef);
  useSyncByIds(!areFlowsVisible, edges, setCrewExecutionEdges, prevCrewEdgeIdsRef);
  useSyncByIds(areFlowsVisible, flowNodes, setCrewExecutionNodes, prevFlowNodeIdsRef, 'flowNodes');
  useSyncByIds(areFlowsVisible, flowEdges, setCrewExecutionEdges, prevFlowEdgeIdsRef, 'flowEdges');
};
