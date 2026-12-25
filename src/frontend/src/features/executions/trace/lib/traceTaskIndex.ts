import type { Trace } from '../../../../types/execution/trace';
import { getTaskId, isRunLevel, traceMeta, type TraceMeta } from './traceClassify';

/**
 * Lookups built once over a run's traces (OTel span hierarchy and task names).
 *
 * The maps are deliberately mutable: grouping traces by agent records the
 * agent of each span it visits, and bucketing a task records a fallback name,
 * so later traces in the same pass see what earlier ones learned.
 */
export interface TaskIndex {
  spanIdToTaskId: Map<string, string>;
  spanIdToAgent: Map<string, string>;
  taskIdToName: Map<string, string>;
  taskIdToAgent: Map<string, string>;
  /**
   * Runtime task id -> the task's id in the tasks table (stamped by the engine
   * as `frontend_task_id`). The task id on a trace is the ENGINE's per-run Task
   * uuid, which has no row in `tasks` — fetching /tasks/{that} is a guaranteed
   * 404, so only this id is ever safe to look up.
   */
  taskIdToConfigId: Map<string, string>;
  /**
   * Runtime task id -> the FULL, untruncated description. Every per-event copy
   * is capped server-side (event_context at 500 chars, trace_metadata.task_name
   * at 200), so the complete text only exists in two places: the task's own
   * task_started span (`task_description_full`, written once per task) and the
   * crew config captured on the crew boundary (`crew_tasks[].description`).
   */
  taskIdToFullDescription: Map<string, string>;
}

/** Agent names that say nothing about which agent did the work. */
const NON_AGENT_SOURCES = new Set(['Unknown Agent', 'task', 'crew']);

function rememberFullDescription(index: TaskIndex, taskId: string, description: string) {
  const known = index.taskIdToFullDescription.get(taskId);
  if (!known || description.length > known.length) {
    index.taskIdToFullDescription.set(taskId, description);
  }
}

function indexFullDescriptions(index: TaskIndex, trace: Trace) {
  const meta = traceMeta(trace);
  const own = meta?.task_description_full;
  const ownTaskId = getTaskId(trace);
  if (own && ownTaskId) {
    rememberFullDescription(index, ownTaskId, String(own));
  }

  const crewTasks = meta?.crew_tasks;
  if (!Array.isArray(crewTasks)) return;
  crewTasks.forEach(entry => {
    if (!entry || typeof entry !== 'object') return;
    const { id, description } = entry as { id?: unknown; description?: unknown };
    if (id && description) {
      rememberFullDescription(index, String(id), String(description));
    }
  });
}

function rememberTaskName(index: TaskIndex, taskId: string, trace: Trace, meta: TraceMeta | null) {
  if (index.taskIdToName.has(taskId)) return;
  // Longest wins: task_name is capped at 200 chars server-side while
  // event_context keeps 500, so neither is reliably the fuller copy.
  // Never truncated here — the row renderer clips for display, and the
  // description dialog needs whatever text we actually have.
  const candidates = [
    meta?.task_name as string | undefined,
    trace.event_type === 'task_started' ? trace.event_context : undefined,
  ].filter((v): v is string => !!v);
  const name = candidates.sort((a, b) => b.length - a.length)[0];
  if (name) {
    index.taskIdToName.set(taskId, name);
  }
}

function rememberTaskConfigAndAgent(index: TaskIndex, taskId: string, trace: Trace, meta: TraceMeta | null) {
  if (!index.taskIdToConfigId.has(taskId)) {
    const configId = meta?.frontend_task_id;
    if (configId) {
      index.taskIdToConfigId.set(taskId, String(configId));
    }
  }

  if (!index.taskIdToAgent.has(taskId)) {
    const agent = trace.event_source;
    if (agent && !NON_AGENT_SOURCES.has(agent)) {
      index.taskIdToAgent.set(taskId, agent);
    }
  }
}

function indexSpanHierarchy(index: TaskIndex, trace: Trace) {
  // A mis-attributed crew boundary carries a task_id; indexing its span would
  // map the CREW span to a task and drag that task's children onto the crew.
  if (isRunLevel(trace)) return;

  const taskId = getTaskId(trace);
  if (trace.span_id && taskId) {
    index.spanIdToTaskId.set(trace.span_id, taskId);
  }
  if (trace.span_id && trace.event_source && trace.event_source !== 'Unknown Agent') {
    index.spanIdToAgent.set(trace.span_id, trace.event_source);
  }
  if (!taskId) return;

  const meta = traceMeta(trace);
  rememberTaskName(index, taskId, trace, meta);
  rememberTaskConfigAndAgent(index, taskId, trace, meta);
}

/** Build the span hierarchy and task indexes over traces sorted by time. */
export function buildTaskIndex(sorted: Trace[]): TaskIndex {
  const index: TaskIndex = {
    spanIdToTaskId: new Map(),
    spanIdToAgent: new Map(),
    taskIdToName: new Map(),
    taskIdToAgent: new Map(),
    taskIdToConfigId: new Map(),
    taskIdToFullDescription: new Map(),
  };
  // Full descriptions come from every trace, run-level ones included: the crew
  // boundary is what carries the captured crew config.
  sorted.forEach(trace => indexFullDescriptions(index, trace));
  sorted.forEach(trace => indexSpanHierarchy(index, trace));
  return index;
}
