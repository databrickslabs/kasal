import type { Node } from 'reactflow';
import type { CrewResponse } from '../../../../../types/workflow/crew';

/** Anything the catalog sorts: crews and flows both carry a name and a created_at. */
export interface CatalogSortable {
  name: string;
  created_at: string;
}

/** Helper: whether a catalog crew is actually a CrewAI flow (its canvas holds a flow node). */
export const isCrewActuallyFlow = (crew: CrewResponse): boolean =>
  crew.nodes?.some((node) => node.type === 'flowNode') || false;

/** Comparator for the catalog sort control: by name, otherwise newest first. */
export const sortCatalogBy = (sort: string) => (a: CatalogSortable, b: CatalogSortable): number =>
  sort === 'name'
    ? a.name.localeCompare(b.name)
    : new Date(b.created_at).getTime() - new Date(a.created_at).getTime();

/** Card styling shared by the crew and flow catalog cards. */
export const catalogCardSx = { height: '100%', cursor: 'pointer', backgroundColor: 'action.hover', backgroundImage: 'none', border: 0, borderRadius: 3, boxShadow: 'none', transition: 'background-color 150ms ease', '&:hover': { bgcolor: 'action.selected' }, '&:focus-visible': { outline: '2px solid', outlineColor: 'text.secondary', outlineOffset: 2 }, '& .MuiCardContent-root': { p: 2.5 }, '& h2': { fontSize: 15, fontWeight: 600, minHeight: 40 }, '& .MuiIconButton-root': { color: 'text.secondary' } };

function isAgentNode(n: Node): boolean {
  return n.type === 'agent' || n.type === 'agentNode'
    || Boolean(n.data && (n.data.type === 'agent' || n.data.agentId || n.data.agentRef))
    || (typeof n.id === 'string' && (n.id.startsWith('agent-') || n.id.startsWith('agent:')));
}

function isTaskNode(n: Node): boolean {
  return n.type === 'task' || n.type === 'taskNode'
    || Boolean(n.data && (n.data.type === 'task' || n.data.taskId || n.data.taskRef))
    || (typeof n.id === 'string' && (n.id.includes('task') || n.id.includes('Task')));
}

/** Agent count shown on a crew card: the largest of the three places a crew can record agents. */
export function countCrewAgents(crew: CrewResponse): number {
  const nodesCount = crew.nodes?.filter(isAgentNode).length || 0;
  const agentsCount = Array.isArray(crew.agents) ? crew.agents.length : 0;
  const agentIdsCount = Array.isArray(crew.agent_ids) ? crew.agent_ids.length : 0;
  return Math.max(nodesCount, agentsCount, agentIdsCount);
}

/** Task count shown on a crew card: the largest of the three places a crew can record tasks. */
export function countCrewTasks(crew: CrewResponse): number {
  const nodesCount = crew.nodes?.filter(isTaskNode).length || 0;
  const tasksCount = Array.isArray(crew.tasks) ? crew.tasks.length : 0;
  const taskIdsCount = Array.isArray(crew.task_ids) ? crew.task_ids.length : 0;
  return Math.max(nodesCount, tasksCount, taskIdsCount);
}
