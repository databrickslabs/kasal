import type { Node } from 'reactflow';
import type { useAgentStore } from '../agent';
import type { TaskService } from '../../api/workflow/TaskService';
import { useErrorStore } from '../error';
import { hiddenMcpServers, mergeToolConfigs, warnOnConfigMismatch } from './toolConfigSync';

type AgentState = ReturnType<typeof useAgentStore.getState>;
type TaskApi = typeof TaskService;

const refreshCrewAgent = async (node: Node, agentStore: AgentState): Promise<Node> => {
  if (node.type !== 'agentNode' || !node.data?.id) return node;
  try {
    // Force refresh from database
    const freshAgent = await agentStore.getAgent(node.data.id, true);
    if (!freshAgent) return node;
    console.log(`[CrewExecution] Refreshed agent ${freshAgent.name} - tools:`, freshAgent.tools);
    warnOnConfigMismatch(
      'agent',
      freshAgent.name,
      node.data as Record<string, unknown>,
      freshAgent as unknown as Record<string, unknown>,
    );
    const mergedToolConfigs = mergeToolConfigs(
      node.data?.tool_configs,
      (freshAgent as unknown as Record<string, unknown>)?.tool_configs,
    );
    return {
      ...node,
      data: {
        ...node.data,
        ...freshAgent,
        // Preserve canvas-specific data
        position: node.data.position,
        // The DB row must not erase a canvas-only tool config (MCP servers)
        ...(mergedToolConfigs !== undefined ? { tool_configs: mergedToolConfigs } : {}),
      }
    };
  } catch (error) {
    console.error(`[CrewExecution] Failed to refresh agent ${node.data.id}:`, error);
    return node;
  }
};

/** Re-reads every agent node from the database. Canvas-only tool config survives. */
export const refreshCrewAgentNodes = async (nodes: Node[]): Promise<Node[]> => {
  const { useAgentStore } = await import('../agent');
  const agentStore = useAgentStore.getState();
  return Promise.all(nodes.map(node => refreshCrewAgent(node, agentStore)));
};

const refreshCrewTask = async (
  node: Node,
  taskService: TaskApi,
  mcpHiddenFromCanvas: string[],
): Promise<Node> => {
  if (node.type !== 'taskNode' || !(node.data?.taskId || node.data?.id)) return node;
  const taskId = node.data.taskId || node.data.id;
  try {
    const freshTask = await taskService.getTask(taskId);
    if (!freshTask) return node;
    // Surface DB/canvas divergence in tools AND tool_configs — an
    // unsaved edit otherwise changes the run with no trace anywhere.
    warnOnConfigMismatch(
      'task',
      freshTask.name,
      node.data as Record<string, unknown>,
      freshTask as unknown as Record<string, unknown>,
    );
    console.log(`[CrewExecution] Refreshed task ${freshTask.name} - tools:`, freshTask.tools);
    const mergedToolConfigs = mergeToolConfigs(
      node.data?.tool_configs,
      (freshTask as unknown as Record<string, unknown>)?.tool_configs,
    );
    const hidden = hiddenMcpServers(node.data?.tool_configs, mergedToolConfigs);
    if (hidden.length > 0) {
      mcpHiddenFromCanvas.push(
        `"${freshTask.name}" will run with MCP server(s) ${hidden.join(', ')} saved on ` +
        'the task, which its node does not show'
      );
    }
    return {
      ...node,
      data: {
        ...node.data,
        ...freshTask,
        taskId: freshTask.id,
        label: freshTask.name,
        // The DB row must not erase a canvas-only tool config (MCP servers)
        ...(mergedToolConfigs !== undefined ? { tool_configs: mergedToolConfigs } : {}),
      }
    };
  } catch (error) {
    console.error(`[CrewExecution] Failed to refresh task ${taskId}:`, error);
    return node;
  }
};

/** Re-reads every task node from the database, and reports MCP servers the canvas hides. */
export const refreshCrewTaskNodes = async (
  nodes: Node[],
): Promise<{ nodes: Node[]; mcpHiddenFromCanvas: string[] }> => {
  const { TaskService } = await import('../../api/workflow/TaskService');
  // Per task: MCP servers the run will use that its node does not show.
  const mcpHiddenFromCanvas: string[] = [];
  const refreshed = await Promise.all(
    nodes.map(node => refreshCrewTask(node, TaskService, mcpHiddenFromCanvas)),
  );
  return { nodes: refreshed, mcpHiddenFromCanvas };
};

/**
 * Refreshes agents, then tasks, before a crew run. MCP servers that a task's
 * DB row adds but its node does not show are reported in the UI; the run proceeds.
 */
export const refreshCrewRunNodes = async (nodes: Node[]): Promise<Node[]> => {
  console.log('[CrewExecution] Refreshing agent data from database before execution');
  const agentsRefreshed = await refreshCrewAgentNodes(nodes);

  console.log('[CrewExecution] Refreshing task data from database before execution');
  const { nodes: tasksRefreshed, mcpHiddenFromCanvas } = await refreshCrewTaskNodes(agentsRefreshed);
  if (mcpHiddenFromCanvas.length > 0) {
    // The run proceeds — the DB selection is real — but the user must be
    // told, in the UI, that it differs from what they are looking at.
    useErrorStore.getState().showErrorMessage(
      `${mcpHiddenFromCanvas.join('; ')}. Open the task and save its MCP selection to keep or remove them.`
    );
  }

  // Log the task nodes
  console.log('[CrewExecution] Task nodes before execution:',
    tasksRefreshed.filter(node => node.type === 'taskNode')
      .map(node => ({
        id: node.id,
        type: node.type,
        data: {
          taskId: node.data?.taskId,
          label: node.data?.label,
          tools: node.data?.tools
        }
      }))
  );
  return tasksRefreshed;
};
