import type { Dispatch, MutableRefObject, RefObject, SetStateAction } from 'react';
import type { Node, Edge } from 'reactflow';
import { AgentService } from '../../../../api/workflow/AgentService';
import { TaskService } from '../../../../api/workflow/TaskService';
import type { Agent } from '../../../../types/workflow/agent';
import type { Task } from '../../../../types/workflow/task';
import type { GeneratedAgent, GeneratedTask, GeneratedCrew, ChatMessage } from '../types/index';
import type { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import { useWorkflowStore } from '../../../../store/workflow';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { ConfigureCrewResult } from '../../../../api/execution/DispatcherService';
import {
  FOCUS_AFTER_CREW,
  FOCUS_AFTER_PLACE,
  FOCUS_AFTER_SAVE_ERROR,
  addToCanvas,
  agentToTaskEdge,
  crewAgentNode,
  crewLayoutPositions,
  crewTaskNode,
  savedAgentNode,
  savedTaskNode,
  scheduleFitView,
  scheduleInputFocus,
  taskContextEdge,
  unsavedAgentNode,
  unsavedTaskNode,
} from './generatedNodes';
import { buildAgentPayload, buildTaskPayload, pickAssignedAgentId, saveErrorDetail } from './generatedEntityPayloads';

export {
  createCrewSkeletonHandler,
  updateAgentNodeDetail,
  updateTaskNodeDetail,
  markNodeError,
  addDependencyEdges,
  type IndexNodeIdMap,
} from './progressiveNodeHandlers';

/** Everything a generation handler may write to, and the canvas it lays out on. */
export interface NodeGenerationOptions {
  setNodes: Dispatch<SetStateAction<Node[]>>;
  setEdges: Dispatch<SetStateAction<Edge[]>>;
  setMessages: Dispatch<SetStateAction<ChatMessage[]>>;
  setLastExecutionJobId: Dispatch<SetStateAction<string | null>>;
  setExecutingJobId: Dispatch<SetStateAction<string | null>>;
  /** The model a generated agent falls back to when it names none. */
  selectedModel: string;
  /** Where generated nodes go; without it they are appended to the canvas. */
  onNodesGenerated?: (nodes: Node[], edges: Edge[]) => void;
  layoutManagerRef?: MutableRefObject<CanvasLayoutManager>;
  /** The chat input, refocused once the canvas has re-rendered. */
  inputRef?: RefObject<HTMLInputElement>;
}

type PlacementOptions = Pick<NodeGenerationOptions, 'setNodes' | 'onNodesGenerated' | 'layoutManagerRef' | 'inputRef'>;

export type AgentGenerationHandlerOptions = PlacementOptions &
  Pick<NodeGenerationOptions, 'setMessages' | 'selectedModel'>;

export type TaskGenerationHandlerOptions = PlacementOptions &
  Pick<NodeGenerationOptions, 'setEdges' | 'setMessages'>;

export type CrewGenerationHandlerOptions = PlacementOptions &
  Pick<NodeGenerationOptions, 'setEdges' | 'setLastExecutionJobId' | 'setExecutingJobId' | 'selectedModel'>;

/** Tell the chat a save failed (the node is still placed locally) and refocus its input. */
function reportSaveFailure(
  options: Pick<NodeGenerationOptions, 'setMessages' | 'inputRef'>,
  kind: 'agent' | 'task',
  name: string,
  error: unknown,
): void {
  const errorMsg: ChatMessage = {
    id: `error-${Date.now()}`,
    type: 'assistant',
    content: `❌ Failed to save ${kind} "${name}"${saveErrorDetail(error)}. The ${kind} will be created locally but won't be persisted.`,
    timestamp: new Date(),
  };
  options.setMessages(prev => [...prev, errorMsg]);
  scheduleInputFocus(options.inputRef, FOCUS_AFTER_SAVE_ERROR);
}

/** Next free agent slot, read from the store's latest nodes. */
function nextAgentPosition(layoutManagerRef: PlacementOptions['layoutManagerRef']) {
  const currentNodes = useWorkflowStore.getState().nodes;
  return layoutManagerRef?.current.getAgentNodePosition(currentNodes, 'crew') || { x: 100, y: 100 };
}

/** Next free task slot, read from the store's latest nodes. */
function nextTaskPosition(layoutManagerRef: PlacementOptions['layoutManagerRef']) {
  const currentNodes = useWorkflowStore.getState().nodes;
  return layoutManagerRef?.current.getTaskNodePosition(currentNodes, 'crew') || { x: 400, y: 100 };
}

function placeSavedAgent(options: AgentGenerationHandlerOptions, savedAgent: Agent): void {
  const newNode = savedAgentNode(savedAgent, nextAgentPosition(options.layoutManagerRef));
  scheduleFitView(100);
  addToCanvas(options, [newNode], []);
  scheduleInputFocus(options.inputRef, FOCUS_AFTER_PLACE);
}

function placeUnsavedAgent(options: AgentGenerationHandlerOptions, agentData: GeneratedAgent): void {
  const newNode = unsavedAgentNode(agentData, nextAgentPosition(options.layoutManagerRef), options.selectedModel);
  scheduleFitView(100);
  addToCanvas(options, [newNode], []);
}

/** Saves a generated agent and places it; a failed save still places it locally. */
export const createAgentGenerationHandler = (options: AgentGenerationHandlerOptions) => {
  return async (agentData: GeneratedAgent) => {
    try {
      const savedAgent = await AgentService.createAgent(buildAgentPayload(agentData, options.selectedModel));
      if (!savedAgent) throw new Error('Failed to save agent');
      placeSavedAgent(options, savedAgent);
    } catch (error) {
      console.error('Error saving agent:', error);
      reportSaveFailure(options, 'agent', agentData.name, error);
      placeUnsavedAgent(options, agentData);
    }
  };
};

function placeSavedTask(
  options: TaskGenerationHandlerOptions,
  taskData: GeneratedTask,
  savedTask: Task,
  assignedAgentId: string,
): void {
  const newNode = savedTaskNode(savedTask, taskData, nextTaskPosition(options.layoutManagerRef));
  scheduleFitView(100);
  const edges = assignedAgentId
    ? [agentToTaskEdge(`agent-${assignedAgentId}`, `task-${savedTask.id}`, useUILayoutStore.getState().layoutOrientation)]
    : [];
  addToCanvas(options, [newNode], edges);
  scheduleInputFocus(options.inputRef, FOCUS_AFTER_PLACE);
}

function placeUnsavedTask(options: TaskGenerationHandlerOptions, taskData: GeneratedTask): void {
  const newNode = unsavedTaskNode(taskData, nextTaskPosition(options.layoutManagerRef));
  scheduleFitView(100);
  addToCanvas(options, [newNode], []);
}

/**
 * Saves a generated task, assigned to the first agent without a task, and
 * places it with its agent edge; a failed save still places it locally.
 */
export const createTaskGenerationHandler = (options: TaskGenerationHandlerOptions) => {
  return async (taskData: GeneratedTask) => {
    try {
      const { nodes, edges } = useWorkflowStore.getState();
      const assignedAgentId = pickAssignedAgentId(nodes, edges);
      const savedTask = await TaskService.createTask(buildTaskPayload(taskData, assignedAgentId));
      if (!savedTask) throw new Error('Failed to save task');
      placeSavedTask(options, taskData, savedTask, assignedAgentId);
    } catch (error) {
      console.error('Error saving task:', error);
      reportSaveFailure(options, 'task', taskData.name, error);
      placeUnsavedTask(options, taskData);
    }
  };
};

/** Agent nodes for a crew, and agent id (or name) → node id for wiring its tasks. */
function buildCrewAgentNodes(agents: Agent[], positions: { x: number; y: number }[], selectedModel: string) {
  const agentIdMap = new Map<string, string>();
  const nodes = agents.map((agent, index) => {
    const nodeId = `agent-${agent.id || Date.now() + index}`;
    agentIdMap.set(agent.id?.toString() || agent.name, nodeId);
    return crewAgentNode(agent, nodeId, positions[index] || { x: 100, y: 100 + index * 150 }, selectedModel);
  });
  return { nodes, agentIdMap };
}

/** Edges into one crew task: from its agent, and from each earlier task in its context. */
function crewTaskEdges(task: Task, taskNodeId: string, nodes: Node[], agentIdMap: Map<string, string>): Edge[] {
  const edges: Edge[] = [];
  const agentNodeId = task.agent_id ? agentIdMap.get(task.agent_id.toString()) : undefined;
  if (agentNodeId) {
    edges.push(agentToTaskEdge(agentNodeId, taskNodeId, useUILayoutStore.getState().layoutOrientation));
  }
  if (Array.isArray(task.context)) {
    task.context.forEach((depTaskId: string) => {
      const sourceTaskId = `task-${depTaskId}`;
      if (nodes.some(n => n.id === sourceTaskId)) edges.push(taskContextEdge(sourceTaskId, taskNodeId));
    });
  }
  return edges;
}

/** Appends each crew task's node to `nodes` and returns the edges into them. */
function appendCrewTasks(
  tasks: Task[],
  positions: { x: number; y: number }[],
  nodes: Node[],
  agentIdMap: Map<string, string>,
): Edge[] {
  const edges: Edge[] = [];
  tasks.forEach((task, index) => {
    const taskNodeId = `task-${task.id || Date.now() + index}`;
    nodes.push(crewTaskNode(task, taskNodeId, positions[index] || { x: 400, y: 100 + index * 150 }));
    edges.push(...crewTaskEdges(task, taskNodeId, nodes, agentIdMap));
  });
  return edges;
}

/** Replaces the canvas with a generated crew, its agents wired to their tasks. */
export const createCrewGenerationHandler = (options: CrewGenerationHandlerOptions) => {
  const { setNodes, setEdges, onNodesGenerated } = options;
  return (crewData: GeneratedCrew) => {
    setNodes([]);
    setEdges([]);
    options.setLastExecutionJobId(null);
    options.setExecutingJobId(null);

    const { agentPositions, taskPositions } = crewLayoutPositions(
      options.layoutManagerRef, crewData.agents?.length || 0, crewData.tasks?.length || 0,
    );
    const { nodes, agentIdMap } = buildCrewAgentNodes(crewData.agents || [], agentPositions, options.selectedModel);
    const edges = appendCrewTasks(crewData.tasks || [], taskPositions, nodes, agentIdMap);

    // The callback adds the nodes itself; adding them here as well duplicated them.
    if (onNodesGenerated) {
      onNodesGenerated(nodes, edges);
    } else {
      setNodes((currentNodes) => [...currentNodes, ...nodes]);
      setEdges((currentEdges) => [...currentEdges, ...edges]);
    }

    // Longer delay than a single node: the whole crew must render before fitting.
    scheduleFitView(500);
    scheduleInputFocus(options.inputRef, FOCUS_AFTER_CREW);
  };
};

/** The dialogs a configure-crew answer may open, staggered so each mounts in turn. */
const CONFIGURE_CREW_DIALOGS = [
  { action: 'open_llm_dialog', event: 'openLLMDialog', delayMs: 100 },
  { action: 'open_maxr_dialog', event: 'openMaxRPMDialog', delayMs: 200 },
  { action: 'open_tools_dialog', event: 'openToolDialog', delayMs: 300 },
] as const;

export const handleConfigureCrew = (configResult: ConfigureCrewResult, inputRef?: RefObject<HTMLInputElement>) => {
  const { actions } = configResult;
  CONFIGURE_CREW_DIALOGS.forEach(({ action, event, delayMs }) => {
    if (!actions?.[action]) return;
    setTimeout(() => {
      window.dispatchEvent(new CustomEvent(event));
    }, delayMs);
  });

  setTimeout(() => {
    inputRef?.current?.focus();
  }, 500);
};
