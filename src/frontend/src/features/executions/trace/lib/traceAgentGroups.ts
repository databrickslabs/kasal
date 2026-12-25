import type { GroupedTrace, Trace, TraceEvent } from '../../../../types/execution/trace';
import { getTaskId, isErrorTrace, isRunLevel, isSpineSourced, traceMeta } from './traceClassify';
import { extractExtraData, extractOutputForDisplay, processTraceEvent } from './traceEventProcessors';
import type { TaskIndex } from './traceTaskIndex';
import { parseTraceTime, traceSpan } from './traceTime';

type AgentTask = GroupedTrace['tasks'][number];

const UNKNOWN_AGENT = 'Unknown Agent';
const UNASSIGNED = 'Unassigned';
/** Placeholder roles the engine stamps when it does not know the agent. */
const UNKNOWN_ROLES = new Set(['UnknownAgent-str', UNKNOWN_AGENT]);
/** Owners an error can carry that are not an agent; its metadata role wins. */
const NON_AGENT_ERROR_OWNERS = new Set(['crew', 'task', 'system', UNKNOWN_AGENT]);

/** The role the engine stamped in `extra_data`, for LLM calls and errors. */
function extraDataRole(trace: Trace, isError: boolean): string | undefined {
  if (trace.event_type !== 'llm_call' && !isError) return undefined;
  if (!trace.extra_data || typeof trace.extra_data !== 'object') return undefined;
  const agentRole = (trace.extra_data as Record<string, unknown>).agent_role as string;
  return agentRole && !UNKNOWN_ROLES.has(agentRole) ? agentRole : undefined;
}

function metadataRole(trace: Trace): string | undefined {
  const metaRole = traceMeta(trace)?.agent_role as string;
  return metaRole && metaRole !== UNKNOWN_AGENT ? metaRole : undefined;
}

/**
 * Which agent a trace belongs to. Records the span's agent as a side effect so
 * the trace's children inherit it.
 */
function resolveAgent(trace: Trace, isError: boolean, index: TaskIndex): string {
  let agent = trace.event_source || UNKNOWN_AGENT;

  if (trace.parent_span_id && index.spanIdToAgent.has(trace.parent_span_id)) {
    agent = index.spanIdToAgent.get(trace.parent_span_id)!;
  }
  if (trace.span_id && agent !== UNKNOWN_AGENT) {
    index.spanIdToAgent.set(trace.span_id, agent);
  }

  const traceTaskId = getTaskId(trace);
  if (traceTaskId && index.taskIdToAgent.has(traceTaskId)) {
    agent = index.taskIdToAgent.get(traceTaskId)!;
  }
  agent = extraDataRole(trace, isError) ?? agent;
  if (isError && NON_AGENT_ERROR_OWNERS.has(agent)) {
    agent = metadataRole(trace) ?? agent;
  }
  return agent;
}

/** Group traces (sorted by time) by the agent that produced them. */
export function groupTracesByAgent(sorted: Trace[], index: TaskIndex): Map<string, Trace[]> {
  const agentMap = new Map<string, Trace[]>();
  sorted.forEach(trace => {
    // Run-level boundaries belong to the spine and are never agent work — drop
    // them here whatever event_source they carry, so a mis-attributed
    // crew_completed cannot surface as a row inside an agent's task.
    if (isRunLevel(trace)) return;

    const isError = isErrorTrace(trace);
    if (!isError && isSpineSourced(trace)) return;

    const agent = resolveAgent(trace, isError, index);
    if (!agentMap.has(agent)) {
      agentMap.set(agent, []);
    }
    agentMap.get(agent)!.push(trace);
  });
  return agentMap;
}

/** Bucket one agent's traces by task, keeping same-named tasks apart. */
function bucketByTask(agentTraces: Trace[], index: TaskIndex): Map<string, Trace[]> {
  const taskMap = new Map<string, Trace[]>();
  const taskIdToUniqueKey = new Map<string, string>();
  let taskCounter = 0;

  const keyFor = (trace: Trace, traceTaskId: string): string => {
    const known = taskIdToUniqueKey.get(traceTaskId);
    if (known !== undefined) return known;
    const baseName = index.taskIdToName.get(traceTaskId)
      || (trace.event_context && trace.event_context !== trace.event_type
          ? trace.event_context
          : 'Task');
    const taskKey = taskMap.has(baseName) ? `${baseName} (${++taskCounter})` : baseName;
    taskIdToUniqueKey.set(traceTaskId, taskKey);
    if (!index.taskIdToName.has(traceTaskId)) {
      index.taskIdToName.set(traceTaskId, baseName);
    }
    return taskKey;
  };

  agentTraces.forEach(trace => {
    const traceTaskId = getTaskId(trace)
      || (trace.parent_span_id ? index.spanIdToTaskId.get(trace.parent_span_id) : undefined)
      || undefined;
    const taskKey = traceTaskId ? keyFor(trace, traceTaskId) : UNASSIGNED;
    if (!taskMap.has(taskKey)) {
      taskMap.set(taskKey, []);
    }
    taskMap.get(taskKey)!.push(trace);
  });
  return taskMap;
}

/**
 * One plan update, one line.
 *
 * A single update writes up to three rows: the engine's own `plan_updated`
 * event and the `todo` tool call's start/finish pair. All three now describe
 * the plan, so without this the timeline shows the same "Plan — 2/5 done" three
 * times in a row and the actual work scrolls out of view.
 *
 * The LAST of a run wins: it reflects the state after the call, and it is the
 * one whose progress matches what happens next.
 */
function collapseAdjacentPlanRows<T extends { type: string }>(events: T[]): T[] {
  const out: T[] = [];
  for (const event of events) {
    const prev = out[out.length - 1];
    if (event.type === 'plan_updated' && prev?.type === 'plan_updated') {
      out[out.length - 1] = event;
      continue;
    }
    out.push(event);
  }
  return out;
}

function visibleEvent(trace: Trace): Omit<TraceEvent, 'duration'> | null {
  const timestamp = parseTraceTime(trace.created_at);
  const processed = processTraceEvent(trace);
  if (!processed) return null;

  return {
    type: processed.type,
    description: processed.description,
    timestamp,
    traceId: typeof trace.id === 'number' ? trace.id : undefined,
    intrinsicMs: processed.durationMs,
    output: extractOutputForDisplay(trace.output),
    extraData: extractExtraData(trace)
  };
}

/**
 * Exhaustive wall-time accounting: build the VISIBLE rows first, then give
 * each row the slice from its own timestamp to the NEXT visible row's (raw
 * traces filtered out by the processors donate their time to the preceding
 * visible row); the last row runs to the task end. By construction the row
 * durations sum to the task span — no time is swallowed invisibly. Intrinsic
 * op times (memory query/save, MCP call) are carried separately as detail —
 * never as the column value.
 */
function taskEvents(taskTraces: Trace[], taskEnd: Date): TraceEvent[] {
  const visibleEvents = taskTraces
    .map(visibleEvent)
    .filter((event): event is NonNullable<typeof event> => event !== null);

  const collapsed = collapseAdjacentPlanRows(visibleEvents);

  return collapsed.map((event, idx) => ({
    ...event,
    duration: idx + 1 < collapsed.length
      ? collapsed[idx + 1].timestamp.getTime() - event.timestamp.getTime()
      : taskEnd.getTime() - event.timestamp.getTime(),
  }));
}

/**
 * The light/chat agent produces only the synthetic "Unassigned" bucket (no
 * crew task). Its label is the user's request (the trace's event_context),
 * falling back to the agent name.
 */
function unassignedRunLabel(taskTraces: Trace[], agentName: string): string {
  const ctx = taskTraces.find(
    t => t.event_context && t.event_context !== t.event_type
  )?.event_context;
  const trimmedCtx = ctx?.trim();
  return trimmedCtx || agentName;
}

function buildTask(
  [taskName, taskTraces]: [string, Trace[]],
  agentName: string,
  runHasTaskIds: boolean,
  index: TaskIndex,
): AgentTask {
  // Flagged so the UI drops the crew "task" framing. Left as "Unassigned" for
  // crew runs (runHasTaskIds), where a stray bucket really is an unattributed
  // task.
  const isUnassignedRun = taskName === UNASSIGNED && !runHasTaskIds;
  const { startTime, endTime, duration } = traceSpan(taskTraces);
  const resolvedTaskId = getTaskId(taskTraces[0]) || undefined;

  return {
    taskName: isUnassignedRun ? unassignedRunLabel(taskTraces, agentName) : taskName,
    taskId: resolvedTaskId,
    configTaskId: resolvedTaskId ? index.taskIdToConfigId.get(resolvedTaskId) : undefined,
    // Full text from the crew config when the run carried one; the capped
    // per-event copy otherwise.
    fullDescription: resolvedTaskId
      ? index.taskIdToFullDescription.get(resolvedTaskId)
      : undefined,
    startTime,
    endTime,
    duration,
    events: taskEvents(taskTraces, endTime),
    unassigned: isUnassignedRun
  };
}

/** One agent's group: its span and its traces bucketed into tasks. */
export function buildAgentGroup(
  agentName: string,
  agentTraces: Trace[],
  runHasTaskIds: boolean,
  index: TaskIndex,
): GroupedTrace {
  const { startTime, endTime, duration } = traceSpan(agentTraces);
  const tasks = Array.from(bucketByTask(agentTraces, index).entries())
    .map(entry => buildTask(entry, agentName, runHasTaskIds, index));
  return { agent: agentName, startTime, endTime, duration, tasks };
}
