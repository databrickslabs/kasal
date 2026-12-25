/**
 * Progressive (SSE-based) crew generation: a skeleton of the plan goes on the
 * canvas first, then each agent and task fills in as its detail arrives.
 */
import type { Dispatch, MutableRefObject, SetStateAction } from 'react';
import type { Edge, Node } from 'reactflow';
import { useUILayoutStore } from '../../../../store/uiLayout';
import { useCrewExecutionStore } from '../../../../store/crewExecution';
import type { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import type {
  PlanReadyData,
  AgentDetailData,
  TaskDetailData,
  EntityErrorData,
  DependenciesResolvedData,
} from '../../../../hooks/global/useCrewGenerationSSE';
import {
  agentToTaskEdge,
  crewLayoutPositions,
  retargetEdges,
  taskContextEdge,
  taskDependencyEdge,
} from './generatedNodes';

type SetNodes = Dispatch<SetStateAction<Node[]>>;
type SetEdges = Dispatch<SetStateAction<Edge[]>>;
type SetJobId = Dispatch<SetStateAction<string | null>>;
type XY = { x: number; y: number };

/** Map from plan index → ReactFlow node id, built during skeleton creation */
export type IndexNodeIdMap = {
  agents: Map<number, string>;
  tasks: Map<number, string>;
};

/**
 * Adopt the plan's process so a fan-out actually fans out. The planner
 * already decided this (independent tasks, no context between them); without
 * carrying it over, the crew rendered as a parallel graph and then ran one
 * task after another because the crew-level process was still 'sequential'.
 * Hierarchical is user-chosen and manager-backed, so never overwrite it.
 */
function adoptPlanProcessType(processType: PlanReadyData['process_type']): void {
  if (processType !== 'parallel' && processType !== 'sequential') return;
  const execStore = useCrewExecutionStore.getState();
  if (execStore.processType !== 'hierarchical') {
    execStore.setProcessType(processType);
  }
}

/** Loading-state agent nodes, registered in `indexMap` and by name. */
function skeletonAgentNodes(
  agents: PlanReadyData['agents'],
  positions: XY[],
  indexMap: Map<number, string>,
): { nodes: Node[]; idByName: Map<string, string> } {
  const idByName = new Map<string, string>();
  const nodes = agents.map((a, i): Node => {
    const nodeId = `agent-skeleton-${i}-${Date.now()}`;
    indexMap.set(i, nodeId);
    idByName.set(a.name, nodeId);
    return {
      id: nodeId,
      type: 'agentNode',
      position: positions[i] || { x: 100, y: 100 + i * 150 },
      data: { label: a.name, role: a.role, loading: true },
    };
  });
  return { nodes, idByName };
}

/** Loading-state task nodes, each with an edge from its assigned agent. */
function skeletonTaskNodes(
  tasks: PlanReadyData['tasks'],
  positions: XY[],
  indexMap: Map<number, string>,
  agentIdByName: Map<string, string>,
  orientation: string | undefined,
): { nodes: Node[]; edges: Edge[]; idByName: Map<string, string> } {
  const idByName = new Map<string, string>();
  const edges: Edge[] = [];
  const nodes = tasks.map((t, i): Node => {
    const nodeId = `task-skeleton-${i}-${Date.now()}`;
    indexMap.set(i, nodeId);
    idByName.set(t.name, nodeId);
    const agentNodeId = t.assigned_agent ? agentIdByName.get(t.assigned_agent) : undefined;
    if (agentNodeId) edges.push(agentToTaskEdge(agentNodeId, nodeId, orientation));
    return {
      id: nodeId,
      type: 'taskNode',
      position: positions[i] || { x: 400, y: 100 + i * 150 },
      data: { label: t.name, loading: true },
    };
  });
  return { nodes, edges, idByName };
}

/** Faded task → task edges from each planned task's `context`, by task name. */
function skeletonDependencyEdges(tasks: PlanReadyData['tasks'], taskIdByName: Map<string, string>): Edge[] {
  const edges: Edge[] = [];
  tasks.forEach(t => {
    if (!Array.isArray(t.context) || t.context.length === 0) return;
    const targetNodeId = taskIdByName.get(t.name);
    if (!targetNodeId) return;
    t.context.forEach((depName: string) => {
      const sourceNodeId = taskIdByName.get(depName);
      if (sourceNodeId && sourceNodeId !== targetNodeId) {
        edges.push(taskDependencyEdge(sourceNodeId, targetNodeId, true));
      }
    });
  });
  return edges;
}

/**
 * Called on `plan_ready`. Clears canvas and creates skeleton nodes with
 * name/role only (loading state).
 */
export function createCrewSkeletonHandler(
  setNodes: SetNodes,
  setEdges: SetEdges,
  setLastExecutionJobId: SetJobId,
  setExecutingJobId: SetJobId,
  layoutManagerRef?: MutableRefObject<CanvasLayoutManager>,
): (plan: PlanReadyData) => IndexNodeIdMap {
  return (plan: PlanReadyData): IndexNodeIdMap => {
    setLastExecutionJobId(null);
    setExecutingJobId(null);
    adoptPlanProcessType(plan.process_type);

    const { agentPositions, taskPositions } = crewLayoutPositions(layoutManagerRef, plan.agents.length, plan.tasks.length);
    const { layoutOrientation } = useUILayoutStore.getState();
    const indexMap: IndexNodeIdMap = { agents: new Map(), tasks: new Map() };

    const agents = skeletonAgentNodes(plan.agents, agentPositions, indexMap.agents);
    const tasks = skeletonTaskNodes(plan.tasks, taskPositions, indexMap.tasks, agents.idByName, layoutOrientation);
    const dependencyEdges = skeletonDependencyEdges(plan.tasks, tasks.idByName);

    // Replace canvas contents
    setNodes([...agents.nodes, ...tasks.nodes]);
    setEdges([...tasks.edges, ...dependencyEdges]);
    return indexMap;
  };
}

/** A skeleton agent node filled in with the saved agent, under its real id. */
function withAgentDetail(node: Node, agent: AgentDetailData['agent'], newNodeId: string, selectedModel: string): Node {
  return {
    ...node,
    id: newNodeId,
    data: {
      ...node.data,
      label: (agent.name as string) || node.data.label,
      agentId: agent.id,
      role: agent.role,
      goal: agent.goal,
      backstory: agent.backstory,
      llm: (agent.llm as string) || selectedModel,
      tools: (agent.tools as string[]) || [],
      loading: false,
    },
  };
}

/** A skeleton task node filled in with the saved task, under its real id. */
function withTaskDetail(node: Node, task: TaskDetailData['task'], newNodeId: string): Node {
  return {
    ...node,
    id: newNodeId,
    data: {
      ...node.data,
      label: (task.name as string) || node.data.label,
      taskId: task.id,
      description: task.description,
      expected_output: task.expected_output,
      tools: (task.tools as string[]) || [],
      tool_configs: (task.tool_configs as Record<string, unknown>) || node.data.tool_configs || {},
      context: (task.context as string[]) || [],
      loading: false,
    },
  };
}

/**
 * Called on `agent_detail`. Updates a skeleton agent node with full details.
 */
export function updateAgentNodeDetail(
  setNodes: SetNodes,
  setEdges: SetEdges,
  indexMap: IndexNodeIdMap,
  selectedModel: string,
) {
  return (data: AgentDetailData) => {
    const oldNodeId = indexMap.agents.get(data.index);
    if (!oldNodeId) return;

    const agent = data.agent;
    const newNodeId = `agent-${agent.id}`;
    indexMap.agents.set(data.index, newNodeId);

    setNodes((prev) => prev.map((n) => (n.id === oldNodeId ? withAgentDetail(n, agent, newNodeId, selectedModel) : n)));
    setEdges((prev) => retargetEdges(prev, oldNodeId, newNodeId));
  };
}

/**
 * Called on `task_detail`. Updates a skeleton task node with full details
 * and adds task-to-task dependency edges.
 */
export function updateTaskNodeDetail(
  setNodes: SetNodes,
  setEdges: SetEdges,
  indexMap: IndexNodeIdMap,
) {
  return (data: TaskDetailData) => {
    const oldNodeId = indexMap.tasks.get(data.index);
    if (!oldNodeId) return;

    const task = data.task;
    const newNodeId = `task-${task.id}`;
    indexMap.tasks.set(data.index, newNodeId);

    setNodes((prev) => prev.map((n) => (n.id === oldNodeId ? withTaskDetail(n, task, newNodeId) : n)));
    setEdges((prev) => retargetEdges(prev, oldNodeId, newNodeId));

    const context = task.context as string[] | undefined;
    if (!Array.isArray(context) || context.length === 0) return;
    const depEdges = context.map((depTaskId: string) => taskContextEdge(`task-${depTaskId}`, newNodeId));
    setEdges((prev) => [...prev, ...depEdges]);
  };
}

/**
 * Called on `entity_error`. Marks a skeleton node with error state.
 */
export function markNodeError(
  setNodes: SetNodes,
  indexMap: IndexNodeIdMap,
) {
  return (data: EntityErrorData) => {
    const map = data.entity_type === 'agent' ? indexMap.agents : indexMap.tasks;
    const nodeId = map.get(data.index);
    if (!nodeId) return;

    setNodes((prev) =>
      prev.map((n) =>
        n.id === nodeId
          ? { ...n, data: { ...n.data, loading: false, error: true, errorMessage: data.error } }
          : n
      )
    );
  };
}

/** The task node holding a saved task id (set by `updateTaskNodeDetail`). */
function findTaskNode(nodes: Node[], taskId: string): Node | undefined {
  return nodes.find((n) => n.type === 'taskNode' && n.data?.taskId === taskId);
}

/**
 * Called on `dependencies_resolved`. Adds/updates task-to-task dependency
 * edges using real DB task IDs (replacing any skeleton-based dep edges).
 */
export function addDependencyEdges(
  setNodes: SetNodes,
  setEdges: SetEdges,
) {
  return (data: DependenciesResolvedData) => {
    const { task_id: targetTaskId, context: depTaskIds } = data;
    if (!depTaskIds || depTaskIds.length === 0) return;

    // Read the current nodes through the updater, which returns them unchanged.
    setNodes((nodes) => {
      const targetNode = findTaskNode(nodes, targetTaskId);
      if (!targetNode) return nodes;

      const newEdges: Edge[] = [];
      depTaskIds.forEach((depId) => {
        const sourceNode = findTaskNode(nodes, depId);
        if (sourceNode) newEdges.push(taskDependencyEdge(sourceNode.id, targetNode.id));
      });

      if (newEdges.length > 0) {
        // Remove any old skeleton dep-edges targeting this node, then add real ones
        setEdges((prev) => [
          ...prev.filter((e) => !(e.id.startsWith('dep-edge-') && e.target === targetNode.id)),
          ...newEdges,
        ]);
      }
      return nodes;
    });
  };
}
