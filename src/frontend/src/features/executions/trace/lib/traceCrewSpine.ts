import type {
  CrewSection,
  GroupedTrace,
  RunConfig,
  RunConfigAgent,
  RunConfigTask,
  TimelineItem,
  Trace,
} from '../../../../types/execution/trace';
import { traceMeta } from './traceClassify';

type TraceTimes = Map<Trace, number>;
type CrewResolver = (trace: Trace) => number | undefined;

/** Index of the last of `sortedTimes` at or before `at` (0 when none is). */
function lastStartedBy(sortedTimes: number[], at: number): number {
  let low = 0;
  let high = sortedTimes.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    if (sortedTimes[mid] <= at) low = mid + 1;
    else high = mid;
  }
  return Math.max(0, low - 1);
}

/**
 * Which crew a trace belongs to. Walks span ancestry first (authoritative —
 * this is the engine's causality DAG). Falls back to "the most recent crew
 * that had started by then" for spans outside our bridge's hierarchy (e.g. the
 * openinference instrumentor's own spans, which we don't parent).
 */
export function createCrewResolver(sorted: Trace[], crewStarts: Trace[], timestamps: TraceTimes): CrewResolver {
  // span_id -> parent_span_id, for walking the DAG up to an owning crew span.
  const spanToParent = new Map<string, string>();
  sorted.forEach(t => {
    if (t.span_id && t.parent_span_id) spanToParent.set(t.span_id, t.parent_span_id);
  });
  const crewSpanToIdx = new Map<string, number>();
  crewStarts.forEach((t, i) => { if (t.span_id) crewSpanToIdx.set(t.span_id, i); });

  const resolvedSpans = new Map<string, number | undefined>();
  const crewStartTimes = crewStarts.map(trace => timestamps.get(trace)!);

  const crewOfAncestry = (spanId: string | undefined): number | undefined => {
    let sid = spanId;
    const seen = new Set<string>();
    let crew: number | undefined;
    while (sid && !seen.has(sid)) {
      if (resolvedSpans.has(sid)) {
        crew = resolvedSpans.get(sid);
        break;
      }
      seen.add(sid);
      crew = crewSpanToIdx.get(sid);
      if (crew !== undefined) break;
      sid = spanToParent.get(sid);
    }
    seen.forEach(span => resolvedSpans.set(span, crew));
    return crew;
  };

  return (trace: Trace) => {
    const crew = crewOfAncestry(trace.span_id);
    if (crew !== undefined) return crew;
    if (crewStarts.length === 0) return undefined;
    // The fallback depends on the trace time, not just its span.
    return lastStartedBy(crewStartTimes, timestamps.get(trace)!);
  };
}

/**
 * Attribute a group to a crew by majority vote over its traces. A single trace
 * can be mis-parented (instrumentor spans we don't own); the bulk of a group's
 * traces reliably descend from one crew kickoff.
 */
export function voteCrew(agentTraces: Trace[], resolveCrewIdx: CrewResolver): number | undefined {
  const votes = new Map<number, number>();
  agentTraces.forEach(t => {
    const idx = resolveCrewIdx(t);
    if (idx !== undefined) votes.set(idx, (votes.get(idx) || 0) + 1);
  });
  let winner: number | undefined;
  let best = 0;
  votes.forEach((count, idx) => {
    if (count > best) { best = count; winner = idx; }
  });
  return winner;
}

function groupAgentsByCrew(agentCrewIdx: (number | undefined)[]): Map<number | undefined, number[]> {
  const agentsByCrew = new Map<number | undefined, number[]>();
  agentCrewIdx.forEach((crew, idx) => {
    const indices = agentsByCrew.get(crew) ?? [];
    indices.push(idx);
    agentsByCrew.set(crew, indices);
  });
  return agentsByCrew;
}

/**
 * The crew spine. Pairs each crew start with the first not-yet-claimed
 * completion after it. Crews within a flow run sequentially, so order pairing
 * is correct and survives a crew that never completed (it simply has no
 * footer).
 */
export function buildCrewSections(
  agents: GroupedTrace[],
  agentCrewIdx: (number | undefined)[],
  crew: { starts: Trace[]; ends: Trace[] },
  timestamps: TraceTimes,
): CrewSection[] {
  if (crew.starts.length === 0) {
    // Light/chat run, or a run whose crew events never made it to the trace:
    // one headerless section so the timeline renders exactly as before.
    return [{ agentIdxs: agents.map((_, i) => i) }];
  }
  const agentsByCrew = groupAgentsByCrew(agentCrewIdx);
  const crewSections: CrewSection[] = [];
  let nextEnd = 0;
  crew.starts.forEach((start, i) => {
    const startAt = timestamps.get(start)!;
    while (nextEnd < crew.ends.length && !(timestamps.get(crew.ends[nextEnd])! >= startAt)) {
      nextEnd++;
    }
    crewSections.push({
      crewName: traceMeta(start)?.crew_name as string | undefined,
      start,
      end: crew.ends[nextEnd++],
      agentIdxs: agentsByCrew.get(i) ?? [],
    });
  });
  // Never drop an agent group: anything unattributed goes to the last section
  // so the timeline stays a complete view of the run.
  const placed = new Set(crewSections.flatMap(s => s.agentIdxs));
  const orphans = agents.map((_, i) => i).filter(i => !placed.has(i));
  if (orphans.length > 0) {
    crewSections[crewSections.length - 1].agentIdxs.push(...orphans);
  }
  return crewSections;
}

function restoredItem(trace: Trace): TimelineItem {
  const meta = traceMeta(trace);
  return {
    kind: 'crew-restored',
    trace,
    // A crew run names the restored unit by TASK; a flow names it by CREW.
    crewName:
      (meta?.crew_name as string | undefined) ||
      (meta?.task_name as string | undefined) ||
      trace.event_source ||
      undefined,
  };
}

const asRecord = (v: unknown): Record<string, unknown> =>
  v && typeof v === 'object' ? (v as Record<string, unknown>) : {};

function checkpointItem(trace: Trace): TimelineItem {
  // The JSON column arrives as a dict over SSE and as a STRING over the REST
  // polling fallback; both have to yield the same item.
  let raw: unknown = trace.output;
  if (typeof raw === 'string') {
    try { raw = JSON.parse(raw); } catch { raw = {}; }
  }
  const extra = asRecord(asRecord(raw).extra_data);
  return {
    kind: 'checkpoint-saved' as const,
    trace,
    unit:
      (extra.unit_key as string | undefined) ||
      (extra.method_name as string | undefined) ||
      (extra.crew_name as string | undefined),
    failed: Boolean(extra.error),
  };
}

function sectionItems(section: CrewSection): TimelineItem[] {
  const items: TimelineItem[] = [];
  if (section.start) {
    items.push({ kind: 'crew-start', trace: section.start, crewName: section.crewName });
  }
  section.agentIdxs.forEach(agentIdx => {
    items.push({ kind: 'agent', agentIdx, nested: !!section.start });
  });
  if (section.end) {
    items.push({ kind: 'crew-end', trace: section.end });
  }
  return items;
}

/** Flatten the spine into render order. */
export function buildTimelineItems(
  crewSections: CrewSection[],
  crewRestored: Trace[],
  checkpointSaved: Trace[],
): TimelineItem[] {
  return [
    // Restored crews first: a resume replays them before running anything, and
    // they are what makes the timeline read as the whole flow rather than only
    // the tail that re-executed.
    ...crewRestored.map(restoredItem),
    ...crewSections.flatMap(sectionItems),
    // Checkpoint writes close out the spine: they are bookkeeping ABOUT the run
    // rather than steps of it, and each carries its own timestamp so the order
    // it happened in stays legible.
    ...checkpointSaved.map(checkpointItem),
  ];
}

/** Run configuration from the first crew_started/execution_started metadata. */
export function extractRunConfig(sorted: Trace[]): RunConfig | undefined {
  for (const trace of sorted) {
    const meta = traceMeta(trace);
    if (meta?.crew_agents && Array.isArray(meta.crew_agents)) {
      return {
        crew_key: meta.crew_key as string | undefined,
        crew_id: meta.crew_id as string | undefined,
        crew_agents: meta.crew_agents as RunConfigAgent[],
        crew_tasks: (meta.crew_tasks || []) as RunConfigTask[],
        crew_inputs: meta.crew_inputs as Record<string, unknown> | undefined,
      };
    }
  }
  return undefined;
}
