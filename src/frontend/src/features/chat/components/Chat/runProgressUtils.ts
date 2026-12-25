import type { TraceEntryData } from '../../types/traceEntry';

/** One-line live status for the collapsed header: the LATEST step's name plus
 *  the first line of its query/answer, so the box visibly progresses while the
 *  crew works (agent → task → memory query → memory answer → tool call → …)
 *  instead of sitting on a static "Working…". Full detail stays behind the
 *  expand chevron. For Memory results the interesting line is the retrieved
 *  context (detail), not the generic "context retrieved" sublabel. */
export function liveStepLine(step: TraceEntryData): { name: string; line: string } {
  const src = step.label === 'Memory' ? step.detail || step.sublabel : step.sublabel || step.detail;
  const line = (src || '').split('\n').map((l) => l.trim()).find((l) => l !== '') || '';
  return { name: step.label, line: line.length > 100 ? `${line.slice(0, 100)}…` : line };
}
