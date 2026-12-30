/**
 * "Open as copy" for a catalog crew: re-create its agent and task rows and
 * return the canvas re-pointed at the copies.
 *
 * This is "start from this crew", not "open this crew" — the catalog card
 * opens a crew in place, on its own rows. The caller must NOT bind the
 * original crew id to the new tab: Save then creates a new crew, where a bound
 * id would repoint the original crew at the copies.
 *
 * The copy is built from the canvas nodes, which carry only part of a row
 * (per-agent LLM overrides, skills and task tool_configs are not on them), so
 * it is a starting point rather than a duplicate.
 */
import type { Edge, Node } from 'reactflow';
import { AgentService } from '../../../../../api/workflow/AgentService';
import { TaskService } from '../../../../../api/workflow/TaskService';
import type { CrewResponse } from '../../../../../types/workflow/crew';
import { agentPayload, taskPayload } from '../../lib/nodePayloads';

type IdMapping = Record<string, string>;

/**
 * The copied agent the canvas connects this task to. Node data carries no
 * agent_id, so the agent->task edge is the only place it lives; with several,
 * the LAST wins, as in a canvas run (JobExecutionService).
 */
function connectedAgentId(task: Node, nodes: Node[], edges: Edge[], idMapping: IdMapping): string | null {
  const agentEdge = edges.filter(edge => edge.target === task.id && idMapping[edge.source]
    && nodes.some(n => n.id === edge.source && n.type === 'agentNode')).pop();
  return agentEdge ? idMapping[agentEdge.source] : null;
}

/** The new row's id, or the failure when the create returned no row. */
function createdId(row: { id?: string | number } | null | undefined, failure: string): string {
  if (row?.id) return row.id.toString();
  throw new Error(failure);
}

async function cloneAgents(nodes: Node[], idMapping: IdMapping): Promise<void> {
  for (const node of nodes) {
    if (node.type !== 'agentNode') continue;
    try {
      const payload = agentPayload(node.data);
      const created = await AgentService.createAgent(payload);
      idMapping[node.id] = createdId(created, `Failed to create agent: ${payload.name}`);
    } catch (err) {
      const error = err as Error;
      console.error('Error creating agent:', error);
      throw new Error(`Failed to create agent: ${error.message}`);
    }
  }
}

async function cloneTasks(nodes: Node[], edges: Edge[], idMapping: IdMapping): Promise<void> {
  for (const node of nodes) {
    if (node.type !== 'taskNode') continue;
    try {
      const payload = taskPayload(node.data, connectedAgentId(node, nodes, edges, idMapping));
      const created = await TaskService.createTask(payload);
      idMapping[node.id] = createdId(created, `Failed to create task: ${payload.name}`);
    } catch (err) {
      const error = err as Error;
      console.error('Error creating task:', error);
      throw new Error(`Failed to create task: ${error.message}`);
    }
  }
}

/** A node id on the copied canvas: agents and tasks follow their new row id. */
function copiedNodeId(node: Node | undefined, id: string, idMapping: IdMapping): string {
  if (node?.type === 'managerNode') return id; // Manager keeps its original ID
  const prefix = node?.type === 'agentNode' ? 'agent' : 'task';
  return `${prefix}-${idMapping[id] || id}`;
}

export async function cloneCatalogCrew(crew: CrewResponse): Promise<{ nodes: Node[]; edges: Edge[] }> {
  const sourceNodes = crew.nodes || [];
  const sourceEdges = crew.edges || [];
  // Old node id -> new row id. Agents first, so a task can find its agent's copy.
  const idMapping: IdMapping = {};
  await cloneAgents(sourceNodes, idMapping);
  await cloneTasks(sourceNodes, sourceEdges, idMapping);

  const nodes = sourceNodes.map(node => ({
    ...node,
    id: copiedNodeId(node, node.id, idMapping),
    type: node.type, // Ensure type is preserved
    data: {
      ...node.data,
      id: node.type === 'managerNode' ? node.data.id : (idMapping[node.id] || node.data.id),
      agentId: node.type === 'agentNode' ? idMapping[node.id] || node.data.agentId : node.data.agentId,
      taskId: node.type === 'taskNode' ? idMapping[node.id] || node.data.taskId : node.data.taskId,
      type: node.type === 'agentNode' ? 'agent' : (node.type === 'managerNode' ? 'manager' : 'task') // Set the internal type field
    }
  }));

  // Update edge source and target IDs to match the new node IDs
  const edges = sourceEdges.map(edge => ({
    ...edge,
    source: copiedNodeId(sourceNodes.find(n => n.id === edge.source), edge.source, idMapping),
    target: copiedNodeId(sourceNodes.find(n => n.id === edge.target), edge.target, idMapping),
  }));

  return { nodes, edges };
}

/**
 * An imported crew file names agents and tasks by the ids of the installation
 * it was exported from. Those rows do not exist here, so the crew would open
 * on the canvas and then answer "Task not found" on the first edit. Create the
 * rows and return the crew re-pointed at them. Saving the crew writes each
 * task node's tool_configs to its new row.
 */
export async function crewWithOwnRows(
  crew: Pick<CrewResponse, 'nodes' | 'edges'>
): Promise<{ nodes: Node[]; edges: Edge[]; agent_ids: string[]; task_ids: string[] }> {
  const { nodes, edges } = await cloneCatalogCrew(crew as CrewResponse);
  const ids = (type: string, key: 'agentId' | 'taskId') =>
    nodes.filter(node => node.type === type && node.data[key]).map(node => String(node.data[key]));
  return { nodes, edges, agent_ids: ids('agentNode', 'agentId'), task_ids: ids('taskNode', 'taskId') };
}
