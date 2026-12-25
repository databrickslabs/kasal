import type { Node } from 'reactflow';
import type { useAgentStore } from '../agent';
import type { TaskService } from '../../api/workflow/TaskService';
import { mergeToolConfigs } from './toolConfigSync';

type AgentState = ReturnType<typeof useAgentStore.getState>;
type TaskApi = typeof TaskService;

const refreshTabAgent = async (node: Node, agentStore: AgentState): Promise<Node> => {
  if (node.type !== 'agentNode' || !node.data?.id) return node;
  try {
    const freshAgent = await agentStore.getAgent(node.data.id, true);
    if (!freshAgent) return node;
    console.log(`[TabExecution] Refreshed agent ${freshAgent.name} - tools:`, freshAgent.tools);
    const mergedToolConfigs = mergeToolConfigs(
      node.data?.tool_configs,
      (freshAgent as unknown as Record<string, unknown>)?.tool_configs,
    );
    return {
      ...node,
      data: {
        ...node.data,
        ...freshAgent,
        position: node.data.position,
        // The DB row must not erase a canvas-only tool config (MCP servers)
        ...(mergedToolConfigs !== undefined ? { tool_configs: mergedToolConfigs } : {}),
      }
    };
  } catch (error) {
    console.error(`[TabExecution] Failed to refresh agent ${node.data.id}:`, error);
    return node;
  }
};

/** Re-reads every agent node of a tab from the database before its run. */
export const refreshTabAgentNodes = async (nodes: Node[]): Promise<Node[]> => {
  console.log('[TabExecution] Refreshing agent data from database before execution');
  const { useAgentStore } = await import('../agent');
  const agentStore = useAgentStore.getState();
  return Promise.all(nodes.map(node => refreshTabAgent(node, agentStore)));
};

/** Warns when a task's canvas tools differ from the database. */
const warnOnTabToolMismatch = (node: Node, freshTask: { name: string; tools?: unknown }): void => {
  // Warn if DB tools differ from canvas — helps catch unsaved edits
  const canvasTools = Array.isArray(node.data?.tools) ? node.data.tools : [];
  const dbTools = Array.isArray(freshTask.tools) ? freshTask.tools : [];
  if (JSON.stringify(canvasTools.map(String).sort()) !== JSON.stringify(dbTools.map(String).sort())) {
    console.warn(
      `[TabExecution] Tool mismatch for task "${freshTask.name}" — canvas: [${canvasTools}], DB: [${dbTools}]. ` +
      `Using DB version. If unexpected, ensure you saved the task after editing tools.`
    );
  }
};

const refreshTabTask = async (node: Node, taskService: TaskApi): Promise<Node> => {
  if (node.type !== 'taskNode' || !(node.data?.taskId || node.data?.id)) return node;
  const taskId = node.data.taskId || node.data.id;
  try {
    const freshTask = await taskService.getTask(taskId);
    if (!freshTask) return node;
    warnOnTabToolMismatch(node, freshTask);
    console.log(`[TabExecution] Refreshed task ${freshTask.name} - tools:`, freshTask.tools);
    const mergedToolConfigs = mergeToolConfigs(
      node.data?.tool_configs,
      (freshTask as unknown as Record<string, unknown>)?.tool_configs,
    );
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
    console.error(`[TabExecution] Failed to refresh task ${taskId}:`, error);
    return node;
  }
};

/** Re-reads every task node of a tab from the database before its run. */
export const refreshTabTaskNodes = async (nodes: Node[]): Promise<Node[]> => {
  console.log('[TabExecution] Refreshing task data from database before execution');
  const { TaskService } = await import('../../api/workflow/TaskService');
  return Promise.all(nodes.map(node => refreshTabTask(node, TaskService)));
};
