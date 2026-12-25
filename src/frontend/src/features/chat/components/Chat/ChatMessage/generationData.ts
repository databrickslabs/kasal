import type { GenerationCompleteData } from '../../../types/dispatcher';
import { isGenieToolRef } from '../../../api/crews';

export type IndexedTask = { task: Record<string, unknown>; taskIndex: number };
export type AgentGroup = { agent: Record<string, unknown>; agentIndex: number; tasks: IndexedTask[] };

/** Wrappers the backend may nest agents/tasks under, searched in this order. */
const NESTED_CONTAINERS = ['result', 'data', 'generation_result'] as const;

/** The array at `source[key]` when it is a non-empty array, else undefined. */
function nonEmptyArrayAt(source: unknown, key: string): Record<string, unknown>[] | undefined {
  if (!source || typeof source !== 'object') return undefined;
  const value = (source as Record<string, unknown>)[key];
  return Array.isArray(value) && value.length > 0 ? (value as Record<string, unknown>[]) : undefined;
}

/** Find `key` directly on `obj`, then under each known wrapper, in that order. */
function findArray(obj: Record<string, unknown>, key: string): Record<string, unknown>[] {
  const direct = nonEmptyArrayAt(obj, key);
  if (direct) return direct;
  for (const container of NESTED_CONTAINERS) {
    const nested = nonEmptyArrayAt(obj[container], key);
    if (nested) return nested;
  }
  return [];
}

/**
 * Normalize generation data by searching for agents/tasks arrays at multiple
 * nesting levels.  The backend may wrap them differently depending on the model
 * or code-path (streaming SSE vs synchronous dispatch).
 */
export function normalizeGenerationData(raw: unknown): { agents: Record<string, unknown>[]; tasks: Record<string, unknown>[] } {
  if (!raw || typeof raw !== 'object') return { agents: [], tasks: [] };

  const obj = raw as Record<string, unknown>;
  return { agents: findArray(obj, 'agents'), tasks: findArray(obj, 'tasks') };
}

/** Check whether any agent or task in the generation data references GenieTool.
 *  Uses the shared, toolNameMap-independent detector so the space selector shows
 *  whenever the crew uses Genie — by name, alias, or tool id — regardless of the
 *  chosen output format (Auto, Data answer (Genie), …) or whether the tool list
 *  has loaded yet. */
export function hasGenieTool(
  agents: Record<string, unknown>[],
  tasks: Record<string, unknown>[],
  toolNameMap: Record<string, string>,
): boolean {
  const isGenie = (t: unknown) => isGenieToolRef(t, toolNameMap);
  for (const a of agents) {
    if (Array.isArray(a.tools) && a.tools.some(isGenie)) return true;
  }
  for (const t of tasks) {
    if (Array.isArray(t.tools) && t.tools.some(isGenie)) return true;
  }
  return false;
}

/** Group each task under the agent it's assigned to (by assigned_agent/agent
 *  name or agent_id), so the crew card reads as "agent → its tasks" instead of
 *  two disconnected lists. Tasks with no resolvable agent fall into `orphanTasks`
 *  (rendered separately), so nothing is ever dropped. */
export function groupTasksUnderAgents(
  agents: Record<string, unknown>[],
  tasks: Record<string, unknown>[],
): { groups: AgentGroup[]; orphanTasks: IndexedTask[] } {
  const norm = (s: unknown) => String(s ?? '').trim().toLowerCase();
  const indexFor = new Map<string, number>();
  agents.forEach((a, i) => {
    for (const key of [norm(a.name), norm(a.role), norm(a.id)]) {
      if (key && !indexFor.has(key)) indexFor.set(key, i);
    }
  });
  const groups: AgentGroup[] = agents.map((agent, agentIndex) => ({ agent, agentIndex, tasks: [] }));
  const orphanTasks: IndexedTask[] = [];
  tasks.forEach((task, taskIndex) => {
    const idx = [norm(task.assigned_agent), norm(task.agent), norm(task.agent_id)]
      .map((k) => (k ? indexFor.get(k) : undefined))
      .find((v) => v !== undefined);
    if (idx !== undefined) groups[idx].tasks.push({ task, taskIndex });
    else orphanTasks.push({ task, taskIndex });
  });
  return { groups, orphanTasks };
}

/**
 * Convert a loaded catalog plan (ReactFlow nodes/edges) into the same
 * { agents, tasks } shape a freshly generated crew uses, so a loaded crew renders
 * with the identical business-friendly card (agents + tasks with descriptions),
 * not a technical Process/Memory/RPM summary. Task→agent links come from the
 * agent→task edges.
 */
export function planToGenerationData(
  plan: { nodes?: unknown[]; edges?: unknown[] } | undefined | null,
): GenerationCompleteData {
  const nodes = (plan?.nodes || []) as Array<{ id?: string; type?: string; data?: Record<string, unknown> }>;
  const edges = (plan?.edges || []) as Array<{ source?: string; target?: string }>;
  const agents: Record<string, unknown>[] = [];
  const tasks: Record<string, unknown>[] = [];
  const agentNodeName = agentNamesById(nodes, agents);

  for (const n of nodes) {
    if (n.type !== 'taskNode') continue;
    const d = (n.data || {}) as Record<string, unknown>;
    const ownerName = ownerNameOfTask(n.id, edges, agentNodeName);
    tasks.push({
      id: d.taskId ?? d.id,
      name: d.label ?? d.name ?? '',
      description: d.description ?? '',
      expected_output: d.expected_output ?? '',
      tools: Array.isArray(d.tools) ? d.tools : [],
      ...(ownerName ? { agent: ownerName } : {}),
    });
  }
  return { agents, tasks };
}

/** Display name of the agent that owns a task node, via an agent→task edge. */
function ownerNameOfTask(
  taskNodeId: string | undefined,
  edges: Array<{ source?: string; target?: string }>,
  agentNodeName: Map<string, string>,
): string | undefined {
  const owningEdge = edges.find((e) => e.target === taskNodeId && String(e.source || '').startsWith('agent-'));
  return owningEdge?.source ? agentNodeName.get(owningEdge.source) : undefined;
}

/** Collect agent nodes into `agents` and return their node id → display name map. */
function agentNamesById(
  nodes: Array<{ id?: string; type?: string; data?: Record<string, unknown> }>,
  agents: Record<string, unknown>[],
): Map<string, string> {
  const agentNodeName = new Map<string, string>();
  for (const n of nodes) {
    if (n.type !== 'agentNode') continue;
    const d = (n.data || {}) as Record<string, unknown>;
    const name = String(d.label ?? d.name ?? d.role ?? '');
    if (n.id) agentNodeName.set(n.id, name);
    agents.push({
      id: d.agentId ?? d.id,
      name,
      role: d.role ?? '',
      goal: d.goal ?? '',
      backstory: d.backstory ?? '',
      tools: Array.isArray(d.tools) ? d.tools : [],
    });
  }
  return agentNodeName;
}
