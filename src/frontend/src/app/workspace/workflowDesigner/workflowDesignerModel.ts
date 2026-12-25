/**
 * Pure rules behind WorkflowDesigner: how flow edges connect, which run to
 * restore on load, and how the workspace panes are laid out.
 */
import type { Connection, Edge, Node } from 'reactflow';

/** The id list of a canvas's nodes or edges, order-free, for change detection. */
export const idsKey = (items: ReadonlyArray<{ id: string }>): string =>
  items.map(item => item.id).sort().join(',');

// Orange for unconfigured; a fresh object per edge
const unconfiguredEdgeStyle = () => ({ stroke: '#ff9800', strokeWidth: 2 });

/**
 * The flow edges after `connection` joins a target that already has incoming
 * edges: every edge into the target is replaced by one edge per source, all
 * carrying the same merge-group metadata.
 */
export const mergedConvergentEdges = (flowEdges: Edge[], connection: Connection): Edge[] => {
  const targetNodeId = connection.target as string;
  const existingEdgesToTarget = flowEdges.filter(e => e.target === targetNodeId);

  // Collect all sources (existing + new)
  const uniqueSources = Array.from(new Set([...existingEdgesToTarget.map(e => e.source), connection.source as string]));

  // Get target handle (use from connection or first existing edge)
  const targetHandleId = connection.targetHandle || existingEdgesToTarget[0]?.targetHandle || 'top';

  // Generate a stable group ID for this merge (sorted for consistency)
  const mergeGroupId = `merge-group-${[...uniqueSources].sort().join('-')}-${targetNodeId}`;

  // Get shared data from first existing edge (if any)
  const sharedData = existingEdgesToTarget[0]?.data || {};

  // Create individual edges for each source with merge metadata
  const newMergedEdges: Edge[] = uniqueSources.map((sourceId, index) => {
    // Find the handle for this source
    const existingEdge = existingEdgesToTarget.find(e => e.source === sourceId);
    const sourceHandle = existingEdge?.sourceHandle ||
                        (sourceId === connection.source ? connection.sourceHandle : null) ||
                        'bottom';

    return {
      id: `${mergeGroupId}-${sourceId}`,
      source: sourceId,
      target: targetNodeId,
      sourceHandle,
      targetHandle: targetHandleId,
      type: 'crewEdge',
      animated: true,
      style: unconfiguredEdgeStyle(),
      data: {
        ...sharedData,
        listenToTaskIds: sharedData.listenToTaskIds || [],
        targetTaskIds: sharedData.targetTaskIds || [],
        mergeGroupId, // Mark this edge as part of a merged group
        isMerged: true,
        mergeGroupSize: uniqueSources.length, // How many edges in this group
        // Only the last edge in the group should show indicators (arrow, warning, labels)
        isLastInGroup: index === uniqueSources.length - 1,
      }
    };
  });

  // Remove ALL existing edges to this target, replace them with the merged ones
  return [...flowEdges.filter(e => e.target !== targetNodeId), ...newMergedEdges];
};

/** A plain edge for a connection into a target nothing else feeds. */
export const newFlowEdge = (connection: Connection): Edge => ({
  id: `${connection.source}-${connection.target}`,
  source: connection.source as string,
  target: connection.target as string,
  sourceHandle: connection.sourceHandle || 'bottom',
  targetHandle: connection.targetHandle || 'top',
  type: 'crewEdge',
  animated: true,
  style: unconfiguredEdgeStyle(),
  data: {
    listenToTaskIds: [],
    targetTaskIds: []
  }
});

/** Whether the canvas has anything the Run button can run. */
export const canvasHasRunnableNodes = (areFlowsVisible: boolean, flowNodes: Node[], nodes: Node[]): boolean =>
  areFlowsVisible
    ? flowNodes.some(node => node.type === 'crewNode')
    : nodes.some(node => ['agentNode', 'taskNode', 'managerNode'].includes(node.type || ''));

export type FinishedStatus = 'completed' | 'failed';

/** A run status as completed/failed, or null while the run is not finished. */
export const finishedStatus = (status: string): FinishedStatus | null => {
  const lowered = status.toLowerCase();
  return lowered === 'completed' || lowered === 'failed' ? lowered : null;
};

export interface RunSummary {
  job_id: string;
  status: string;
  execution_type?: string;
  run_name?: string;
}

/** Whether a run was a flow execution. */
export const isFlowRun = (run: RunSummary): boolean =>
  run.execution_type === 'flow' || Boolean(run.run_name?.toLowerCase().includes('flow'));

/**
 * The run whose visual indicators to restore on load: the most recent running
 * (or queued) one, else the most recent one if it finished. This preserves
 * visual indicators across page refreshes.
 */
export const runToRestore = <T extends RunSummary>(runHistory: T[]): { run: T; running: boolean } | null => {
  if (runHistory.length === 0) return null;
  const runningRun = runHistory.find(run =>
    run.status.toLowerCase() === 'running' ||
    run.status.toLowerCase() === 'queued'
  );
  if (runningRun) return { run: runningRun, running: true };
  const mostRecentRun = runHistory[0];
  return finishedStatus(mostRecentRun.status) ? { run: mostRecentRun, running: false } : null;
};
