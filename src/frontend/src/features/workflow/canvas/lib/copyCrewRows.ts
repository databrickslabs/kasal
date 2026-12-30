import type { Node } from 'reactflow';
import { AgentService, type Agent } from '../../../../api/workflow/AgentService';
import { TaskService, type Task } from '../../../../api/workflow/TaskService';
import { agentPayload, taskPayload } from '../../crews/lib/nodePayloads';

/** A row without what identifies it, so that creating it makes a new one. */
function withoutIdentity<T extends object>(row: T): T {
  const copy = { ...row } as Record<string, unknown>;
  for (const key of ['id', 'created_at', 'updated_at', 'group_id', 'created_by_email']) delete copy[key];
  return copy as T;
}

/** What a run left on a node is not part of its copy. */
const RUN_STATE = { isActive: false, isCompleted: false, status: undefined, loading: false };

/**
 * The saved row, which holds more than the node shows (skills, tool settings, model
 * overrides). A node that was never saved has only what is on the canvas.
 */
async function savedRow<T>(id: unknown, read: (id: string) => Promise<T | null>, name: string): Promise<T | null> {
  if (!id) return null;
  const row = await read(String(id));
  if (!row) throw new Error(`"${name}" could not be read`);
  return row;
}

async function copyAgent(node: Node): Promise<Node> {
  const { data } = node;
  const row = await savedRow<Agent>(data.agentId, id => AgentService.getAgent(id), data.label);
  const created = await AgentService.createAgent(row ? withoutIdentity(row) : agentPayload(data));
  if (!created?.id) throw new Error(`"${data.label}" could not be copied`);
  const id = String(created.id);
  return { ...node, id: `agent-${id}`, data: { ...data, ...RUN_STATE, id, agentId: id } };
}

async function copyTask(node: Node, newTaskIds: Map<string, string>): Promise<Node> {
  const { data } = node;
  const row = await savedRow<Task>(data.taskId, id => TaskService.getTask(id), data.label);
  const source: Partial<Task> = row ? withoutIdentity(row) : taskPayload(data, null);
  // A task outside the copy is not connected to it, so it is no context of it.
  const context = (source.context ?? []).flatMap(id => newTaskIds.get(String(id)) ?? []);
  // The agent is the edge on the canvas; saving the crew writes it to the row.
  const created = await TaskService.createTask({ ...source, context, agent_id: null });
  if (!created?.id) throw new Error(`"${data.label}" could not be copied`);
  const id = String(created.id);
  return { ...node, id: `task-${id}`, data: { ...data, ...RUN_STATE, id, taskId: id, agent_id: undefined, context } };
}

/** Copies of agent and task nodes, each on a new row, by the id of the original. */
export async function copyCrewRows(nodes: Node[]): Promise<Map<string, Node>> {
  const copies = new Map<string, Node>();
  const newTaskIds = new Map<string, string>();
  for (const node of nodes) {
    const isTask = node.type === 'taskNode';
    const copy = isTask ? await copyTask(node, newTaskIds) : await copyAgent(node);
    if (isTask) newTaskIds.set(String(node.data.taskId), String(copy.data.taskId));
    copies.set(node.id, copy);
  }
  return copies;
}
