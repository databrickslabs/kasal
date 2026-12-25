import { useCallback, useEffect, useState } from 'react';
import type { Edge } from 'reactflow';
import type { FlowOutputContract } from '../../FlowOutputSchema';
import type { EdgeFormState, FlowLogicType, HITLConfig, UpdateEdgeForm } from '../edgeConfigTypes';
import { idsFromKey, INITIAL_EDGE_FORM, joinAdjustedLogicType, loadEdgeForm, type EdgeEndpoints } from '../edgeConfigModel';

/** The connection form, reloaded from the edge whenever the edge changes. */
export const useEdgeConfigForm = (edge: Edge | null, sourceContract: FlowOutputContract | undefined) => {
  const [form, setForm] = useState<EdgeFormState>(INITIAL_EDGE_FORM);
  const update = useCallback<UpdateEdgeForm>(patch => {
    setForm(prev => ({ ...prev, ...patch }));
  }, []);
  const updateHitl = useCallback((patch: Partial<HITLConfig>) => {
    setForm(prev => ({ ...prev, hitl: { ...prev.hitl, ...patch } }));
  }, []);

  // Load existing configuration when edge changes
  useEffect(() => {
    setForm(prev => loadEdgeForm(prev, edge?.data, sourceContract));
  }, [edge, sourceContract]);

  return { form, update, updateHitl };
};

/**
 * Auto-include all source/target tasks — task selection was removed from the UI.
 * The edge endpoints already define source → target, so we listen to every source
 * task (wait-for-all of the source crew) and run every target task by default.
 */
export const useAutoIncludeEdgeTasks = (
  open: boolean,
  edgeId: string | undefined,
  endpoints: EdgeEndpoints,
  update: UpdateEdgeForm,
) => {
  const { sourceTaskIdsKey, targetTaskIdsKey } = endpoints;
  useEffect(() => {
    if (!open) return;
    update({ listenToTaskIds: idsFromKey(sourceTaskIdsKey), targetTaskIds: idsFromKey(targetTaskIdsKey) });
  }, [open, edgeId, sourceTaskIdsKey, targetTaskIdsKey, update]);
};

/** Auto-adjust the logic type when this edge becomes (or stops being) a join. */
export const useJoinLogicType = (isJoin: boolean, logicType: FlowLogicType, update: UpdateEdgeForm) => {
  useEffect(() => {
    const adjusted = joinAdjustedLogicType(isJoin, logicType);
    if (adjusted !== logicType) update({ logicType: adjusted });
  }, [isJoin, logicType, update]);
};
