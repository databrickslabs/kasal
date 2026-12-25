import type { Trace } from '../../../../types/execution/trace';

export type TraceMeta = Record<string, unknown>;

/** The trace's metadata as a record, or null when it carries none. */
export const traceMeta = (trace: Trace): TraceMeta | null =>
  trace.trace_metadata && typeof trace.trace_metadata === 'object'
    ? (trace.trace_metadata as TraceMeta)
    : null;

// Helper function to extract task_id from trace
export const getTaskId = (trace: Trace): string | null => {
  if (trace.task_id) return trace.task_id;
  const metadata = traceMeta(trace);
  if (metadata?.task_id) return metadata.task_id as string;
  if (trace.extra_data && typeof trace.extra_data === 'object') {
    const extraData = trace.extra_data as Record<string, unknown>;
    if (extraData.task_id) return extraData.task_id as string;
  }
  return null;
};

// Flow-level rows only. Crew starts/completions are NOT global — they belong to
// their own section of the spine (see crewSections in processTraces). Rendering
// them globally is what produced N stacked "CREW STARTED" banners with no run
// structure.
//
// Classified by event_type ALONE, never by event_source. A crew/flow boundary
// is run-level by definition, but the backend used to stamp it with whatever
// agent/task was last active (the ambient event context leaked onto it), so
// rows exist with event_source=<agent role>. Keying off event_source let those
// fall through into the agent's task and render "Crew Completed" as an event
// row mid-task. Type is the reliable signal, and it also fixes runs already
// recorded that way.
const FLOW_START_TYPES = new Set(['flow_started']);
const FLOW_END_TYPES = new Set(['flow_completed']);
const CREW_START_TYPES = new Set(['crew_started', 'execution_started']);
const CREW_END_TYPES = new Set(['crew_completed', 'execution_completed']);
// Work a resume RESTORED rather than executed — a CREW in a flow, a TASK in
// a crew. Run-level like the crew boundaries: it belongs to the spine, not
// inside an agent's task, and would otherwise be dropped by the agent pass.
const RESTORED_TYPES = new Set(['crew_checkpoint_restored', 'task_checkpoint_restored']);
// A checkpoint WRITE. Run-level for the same reason as a restore: it belongs
// to the flow's spine, not inside an agent's task, and the agent pass would
// otherwise drop it.
const CHECKPOINT_SAVED_TYPES = new Set(['flow_checkpoint_saved', 'checkpoint_unit_saved']);
const RUN_LEVEL_TYPES = new Set([
  ...FLOW_START_TYPES, ...FLOW_END_TYPES, ...CREW_START_TYPES, ...CREW_END_TYPES,
  ...RESTORED_TYPES, ...CHECKPOINT_SAVED_TYPES,
]);

const hasType = (types: Set<string>) => (t: Trace): boolean => types.has(t.event_type);

export const isFlowStart = hasType(FLOW_START_TYPES);
export const isFlowEnd = hasType(FLOW_END_TYPES);
export const isCrewStart = hasType(CREW_START_TYPES);
export const isCrewEnd = hasType(CREW_END_TYPES);
export const isCrewRestored = hasType(RESTORED_TYPES);
export const isCheckpointSaved = hasType(CHECKPOINT_SAVED_TYPES);
export const isRunLevel = hasType(RUN_LEVEL_TYPES);

/** Orchestration bookkeeping, never shown: dropped before anything else runs. */
export const isOrchestratorTrace = (trace: Trace): boolean =>
  trace.event_source === 'Task Orchestrator' || trace.event_context === 'task_management';

export const isErrorTrace = (trace: Trace): boolean =>
  Boolean(trace.event_type?.includes('failed') || trace.event_type?.includes('error'));

const SPINE_SOURCES = new Set(['crew', 'flow', 'task', 'system']);

/** Emitted by the crew/flow machinery itself rather than by an agent. */
export const isSpineSourced = (trace: Trace): boolean =>
  SPINE_SOURCES.has(trace.event_source?.toLowerCase()) || isOrchestratorTrace(trace);
