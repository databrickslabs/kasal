import { useEffect, useState } from 'react';
import { useReactFlow } from 'reactflow';
import { ToolService, Tool } from '../../../../../../api/tools/ToolService';
import { useAgentStore } from '../../../../../../store/agent';
import { useTaskExecutionStore } from '../../../../../../store/taskExecutionStore';
import { findTaskStoreKey } from '../../../../../../utils/taskIdUtils';
import { type Agent } from '../../../../../../types/workflow/agent';
import { findAssignedAgentId } from '../taskNodeModel';

/**
 * The agent wired to this task on the canvas — its skills feed task tools
 * (e.g. the UCMV generator's domain context), so the form shows them.
 */
export const useAssignedAgent = (isEditing: boolean, id: string): Agent | undefined => {
  const { getNodes, getEdges } = useReactFlow();
  const getAgent = useAgentStore(state => state.getAgent);
  const [assignedAgent, setAssignedAgent] = useState<Agent | undefined>();
  useEffect(() => {
    if (!isEditing) return;
    const agentId = findAssignedAgentId(id, getNodes(), getEdges());
    if (!agentId) { setAssignedAgent(undefined); return; }
    let cancelled = false;
    void getAgent(String(agentId)).then(agent => { if (!cancelled) setAssignedAgent(agent ?? undefined); });
    return () => { cancelled = true; };
  }, [isEditing, id, getNodes, getEdges, getAgent]);
  return assignedAgent;
};

const fetchEnabledTools = async (setTools: (tools: Tool[]) => void) => {
  try {
    const tools = await ToolService.listEnabledTools();
    setTools(tools);
  } catch (error) {
    console.error('Error fetching tools:', error);
  }
};

/** The enabled tools for the task form: loaded on mount and again whenever the form opens. */
export const useTaskNodeTools = (isEditing: boolean): Tool[] => {
  const [availableTools, setAvailableTools] = useState<Tool[]>([]);
  useEffect(() => {
    if (isEditing) {
      void fetchEnabledTools(setAvailableTools);
    }
  }, [isEditing]);
  useEffect(() => {
    void fetchEnabledTools(setAvailableTools);
  }, []);
  return availableTools;
};

/** Deterministic task execution state lookup using shared utility. */
export const useTaskStatus = (taskId: string, label: string) => useTaskExecutionStore(state => {
  const key = findTaskStoreKey(state.taskStates, taskId, label);
  return key ? state.taskStates.get(key) ?? null : null;
});

export type TaskStatus = ReturnType<typeof useTaskStatus>;
