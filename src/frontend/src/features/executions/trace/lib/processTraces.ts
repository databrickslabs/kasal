import type { ProcessedTraces, Trace } from '../../../../types/execution/trace';
import {
  getTaskId,
  isCheckpointSaved,
  isCrewEnd,
  isCrewRestored,
  isCrewStart,
  isFlowEnd,
  isFlowStart,
  isOrchestratorTrace,
} from './traceClassify';
import { buildAgentGroup, groupTracesByAgent } from './traceAgentGroups';
import {
  buildCrewSections,
  buildTimelineItems,
  createCrewResolver,
  extractRunConfig,
  voteCrew,
} from './traceCrewSpine';
import { buildTaskIndex } from './traceTaskIndex';
import { parseTraceTime } from './traceTime';

export { formatTraceDuration, formatTraceOffset, parseTraceTime } from './traceTime';

const emptyTraces = (): ProcessedTraces =>
  ({ agents: [], globalEvents: { start: [], end: [] }, crewSections: [], timelineItems: [] });

/** Visible traces in time order, with each trace's parsed timestamp. */
function sortVisible(rawTraces: Trace[]) {
  const filteredTraces = rawTraces.filter(trace => !isOrchestratorTrace(trace));
  const timestamps = new Map(filteredTraces.map(trace =>
    [trace, parseTraceTime(trace.created_at).getTime()] as const
  ));
  const sorted = filteredTraces.sort((a, b) => timestamps.get(a)! - timestamps.get(b)!);
  return { sorted, timestamps };
}

/**
 * Collapsed to a single row each: one JOB can kick the flow off more than once
 * — a HITL gate pauses the flow, then checkpoint-resume rebuilds and kicks it
 * off again, so the run legitimately emits several flow_started events. The
 * timeline shows one run, so it shows the FIRST start and the LAST completion.
 */
function flowBoundaries(sorted: Trace[]): ProcessedTraces['globalEvents'] {
  const flowStarts = sorted.filter(isFlowStart);
  const flowEnds = sorted.filter(isFlowEnd);
  return {
    start: flowStarts.length > 0 ? [flowStarts[0]] : [],
    end: flowEnds.length > 0 ? [flowEnds[flowEnds.length - 1]] : []
  };
}

/**
 * Process raw traces into hierarchical structure for display.
 *
 * Exported for unit testing (the agent/task grouping, including the task-less
 * light-agent path, is non-trivial enough to test in isolation).
 */
export function processTraces(rawTraces: Trace[]): ProcessedTraces {
  const { sorted, timestamps } = sortVisible(rawTraces);
  if (sorted.length === 0) return emptyTraces();

  const globalStart = parseTraceTime(sorted[0].created_at);
  const globalEnd = parseTraceTime(sorted[sorted.length - 1].created_at);

  const crew = { starts: sorted.filter(isCrewStart), ends: sorted.filter(isCrewEnd) };
  const resolveCrewIdx = createCrewResolver(sorted, crew.starts, timestamps);
  const index = buildTaskIndex(sorted);
  const agentMap = groupTracesByAgent(sorted, index);

  // A run with NO task ids anywhere is the single light/chat agent path
  // (Agent.kickoff_async) — there is no crew task, so its traces must not be
  // framed as an "Unassigned" task in the timeline. Crew runs always carry task
  // ids, so a stray unattributed trace there still shows under "Unassigned".
  const runHasTaskIds = sorted.some(t => !!getTaskId(t));

  const agents: ProcessedTraces['agents'] = [];
  // Owning crew per agent group, parallel to `agents` (index-aligned).
  const agentCrewIdx: (number | undefined)[] = [];
  agentMap.forEach((agentTraces, agentName) => {
    if (agentTraces.length === 0) return;
    agents.push(buildAgentGroup(agentName, agentTraces, runHasTaskIds, index));
    agentCrewIdx.push(voteCrew(agentTraces, resolveCrewIdx));
  });

  const crewSections = buildCrewSections(agents, agentCrewIdx, crew, timestamps);
  // Restores and checkpoint writes are collected, not just classified: the
  // agent pass excludes them as run-level, and without this they would be
  // excluded from everything.
  const timelineItems = buildTimelineItems(
    crewSections,
    sorted.filter(isCrewRestored),
    sorted.filter(isCheckpointSaved),
  );

  return {
    globalStart,
    globalEnd,
    totalDuration: globalEnd.getTime() - globalStart.getTime(),
    agents,
    globalEvents: flowBoundaries(sorted),
    crewSections,
    timelineItems,
    runConfig: extractRunConfig(sorted),
  };
}
