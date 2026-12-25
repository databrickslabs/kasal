/**
 * Canvas nodes and edges for what the assistant generates, and the canvas
 * side effects (fit view, input focus) that follow placing them.
 *
 * Pure builders: none of these touch a store, so the handlers in
 * `nodeGenerationHandlers.ts` and `progressiveNodeHandlers.ts` stay an outline.
 */
import type { Dispatch, MutableRefObject, RefObject, SetStateAction } from 'react';
import type { Edge, Node } from 'reactflow';
import type { Agent } from '../../../../types/workflow/agent';
import type { Task } from '../../../../types/workflow/task';
import type { GeneratedAgent, GeneratedTask } from '../types/index';
import type { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import { EdgeCategory, getEdgeStyleConfig } from '../../../../config/edgeConfig';

type XY = { x: number; y: number };

/** Where generated nodes go: the parent's callback, else straight onto the canvas. */
export interface CanvasSink {
  setNodes: Dispatch<SetStateAction<Node[]>>;
  setEdges?: Dispatch<SetStateAction<Edge[]>>;
  onNodesGenerated?: (nodes: Node[], edges: Edge[]) => void;
}

/** Focus retries after a node is placed: the canvas steals focus while it re-renders. */
export const FOCUS_AFTER_PLACE = [100, 300, 500, 800, 1200] as const;
export const FOCUS_AFTER_SAVE_ERROR = [100, 300, 500, 800] as const;
export const FOCUS_AFTER_CREW = [300, 500, 800, 1200] as const;

/** Ask the canvas to fit its view to the nodes once they have rendered. */
export function scheduleFitView(delayMs: number): void {
  setTimeout(() => {
    window.dispatchEvent(new Event('fitViewToNodesInternal'));
  }, delayMs);
}

/** Give the chat input its focus back, retrying at each delay. */
export function scheduleInputFocus(
  inputRef: RefObject<HTMLInputElement> | undefined,
  delays: readonly number[],
): void {
  delays.forEach(delay => {
    setTimeout(() => {
      inputRef?.current?.focus();
    }, delay);
  });
}

/**
 * Hand nodes to `onNodesGenerated` directly (nesting it in `setNodes` raced and
 * returned unchanged nodes); without a callback, append them to the canvas.
 */
export function addToCanvas(sink: CanvasSink, nodes: Node[], edges: Edge[]): void {
  if (sink.onNodesGenerated) {
    sink.onNodesGenerated(nodes, edges);
    return;
  }
  sink.setNodes(current => [...current, ...nodes]);
  if (edges.length > 0) sink.setEdges?.(current => [...current, ...edges]);
}

/** Positions for a whole crew, or none when no layout manager is mounted. */
export function crewLayoutPositions(
  layoutManagerRef: MutableRefObject<CanvasLayoutManager> | undefined,
  agentCount: number,
  taskCount: number,
): { agentPositions: XY[]; taskPositions: XY[] } {
  const layout = layoutManagerRef?.current.getCrewLayoutPositions(agentCount, taskCount, 'crew');
  return layout || { agentPositions: [], taskPositions: [] };
}

/* ------------------------------------------------------------------ */
/*  Edges                                                              */
/* ------------------------------------------------------------------ */

/** Agent → task edge, its handles following the canvas orientation. */
export function agentToTaskEdge(agentNodeId: string, taskNodeId: string, orientation: string | undefined): Edge {
  const vertical = orientation === 'vertical';
  return {
    id: `edge-${agentNodeId}-${taskNodeId}`,
    source: agentNodeId,
    target: taskNodeId,
    type: 'default',
    animated: false,
    sourceHandle: vertical ? 'bottom' : 'right',
    targetHandle: vertical ? 'top' : 'left',
    style: getEdgeStyleConfig(EdgeCategory.AGENT_TO_TASK, false),
  };
}

/** Task → task edge for a task's `context`, drawn right-to-left handle. */
export function taskContextEdge(sourceNodeId: string, targetNodeId: string): Edge {
  return {
    id: `edge-${sourceNodeId}-${targetNodeId}`,
    source: sourceNodeId,
    target: targetNodeId,
    sourceHandle: 'right',
    targetHandle: 'left',
    type: 'default',
    animated: true,
    style: getEdgeStyleConfig(EdgeCategory.TASK_TO_TASK, true),
  };
}

/** Dependency edge of a progressive generation; `faded` while it is only planned. */
export function taskDependencyEdge(sourceNodeId: string, targetNodeId: string, faded = false): Edge {
  const style = getEdgeStyleConfig(EdgeCategory.TASK_TO_TASK, true);
  return {
    id: `dep-edge-${sourceNodeId}-${targetNodeId}`,
    source: sourceNodeId,
    target: targetNodeId,
    type: 'default',
    animated: true,
    style: faded ? { ...style, opacity: 0.5 } : style,
  };
}

/** Point every edge that touched `oldNodeId` at `newNodeId`, ids included. */
export function retargetEdges(edges: Edge[], oldNodeId: string, newNodeId: string): Edge[] {
  return edges.map(e => {
    let updated = e;
    if (e.source === oldNodeId) updated = { ...updated, source: newNodeId, id: updated.id.replace(oldNodeId, newNodeId) };
    if (e.target === oldNodeId) updated = { ...updated, target: newNodeId, id: updated.id.replace(oldNodeId, newNodeId) };
    return updated;
  });
}

/* ------------------------------------------------------------------ */
/*  Single generated agent / task                                      */
/* ------------------------------------------------------------------ */

/** The node for an agent the backend saved. */
export function savedAgentNode(savedAgent: Agent, position: XY): Node {
  return {
    id: `agent-${savedAgent.id}`,
    type: 'agentNode',
    position,
    data: {
      label: savedAgent.name,
      agentId: savedAgent.id,
      role: savedAgent.role,
      goal: savedAgent.goal,
      backstory: savedAgent.backstory,
      llm: savedAgent.llm,
      tools: savedAgent.tools || [],
      skills: savedAgent.skills || [],
      agent: savedAgent,
    },
  };
}

/** The local-only node for an agent the backend failed to save. */
export function unsavedAgentNode(agentData: GeneratedAgent, position: XY, selectedModel: string): Node {
  return {
    id: `agent-${Date.now()}`,
    type: 'agentNode',
    position,
    data: {
      label: agentData.name,
      role: agentData.role,
      goal: agentData.goal,
      backstory: agentData.backstory,
      llm: agentData.advanced_config?.llm || selectedModel,
      tools: agentData.tools || [],
      skills: agentData.skills || [],
      agent: agentData,
    },
  };
}

/** The LLM's guardrail suggestion; stored on the node, never in its config. */
function guardrailSuggestion(generated: unknown, config: Task['config'] | undefined): unknown {
  return (generated as { llm_guardrail?: unknown }).llm_guardrail || config?.llm_guardrail || null;
}

/** The node for a task the backend saved. */
export function savedTaskNode(savedTask: Task, taskData: GeneratedTask, position: XY): Node {
  return {
    id: `task-${savedTask.id}`,
    type: 'taskNode',
    position,
    data: {
      label: savedTask.name,
      taskId: savedTask.id,
      description: savedTask.description,
      expected_output: savedTask.expected_output,
      tools: savedTask.tools || [],
      human_input: savedTask.config?.human_input || false,
      async_execution: savedTask.async_execution || false,
      config: savedTask.config,
      llm_guardrail: guardrailSuggestion(taskData, savedTask.config),
      task: savedTask,
    },
  };
}

/** The local-only node for a task the backend failed to save. */
export function unsavedTaskNode(taskData: GeneratedTask, position: XY): Node {
  return {
    id: `task-${Date.now()}`,
    type: 'taskNode',
    position,
    data: {
      label: taskData.name,
      description: taskData.description,
      expected_output: taskData.expected_output,
      tools: taskData.tools || [],
      human_input: taskData.advanced_config?.human_input || false,
      async_execution: taskData.advanced_config?.async_execution || false,
      task: taskData,
    },
  };
}

/* ------------------------------------------------------------------ */
/*  Whole generated crew                                               */
/* ------------------------------------------------------------------ */

/** A crew agent's node. */
export function crewAgentNode(agent: Agent, nodeId: string, position: XY, selectedModel: string): Node {
  return {
    id: nodeId,
    type: 'agentNode',
    position,
    data: {
      label: agent.name,
      agentId: agent.id,
      role: agent.role,
      goal: agent.goal,
      backstory: agent.backstory,
      llm: agent.llm || selectedModel,
      tools: agent.tools || [],
      agent: agent,
    },
  };
}

/**
 * A crew task's node. The guardrail is kept at the top level as a suggestion
 * and left out of the config, so its toggle starts disabled until the user
 * turns it on.
 */
export function crewTaskNode(task: Task, nodeId: string, position: XY): Node {
  const configWithoutGuardrail = task.config ? { ...task.config, llm_guardrail: undefined } : undefined;
  return {
    id: nodeId,
    type: 'taskNode',
    position,
    data: {
      label: task.name,
      taskId: task.id,
      description: task.description,
      expected_output: task.expected_output,
      tools: task.tools || [],
      tool_configs: task.tool_configs || {},
      human_input: task.config?.human_input || false,
      async_execution: task.async_execution || false,
      context: task.context || [],
      config: configWithoutGuardrail,
      llm_guardrail: guardrailSuggestion(task, task.config),
      task: task,
    },
  };
}
