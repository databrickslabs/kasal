/**
 * How long a run took, from its trace events or, failing those, from its own
 * timestamps. Pure: the fetching and caching live in ExecutionHistoryService.
 */
import type { Run } from '../../types/execution/run';
import type { Trace } from '../../types/execution/trace';

const TERMINAL_STATUSES = new Set(['COMPLETED', 'FAILED', 'CANCELLED']);

/** Only a finished run has a duration to show. */
export function isFinishedRun(run: Run): boolean {
  return TERMINAL_STATUSES.has((run.status || '').toUpperCase());
}

/**
 * Parse a timestamp string as UTC.
 * Backend sends timestamps without timezone suffix (e.g., "2025-02-06T10:00:00")
 * which JavaScript would interpret as local time. This function ensures UTC parsing.
 */
export function parseAsUTC(timestamp: string | null | undefined): Date {
  if (!timestamp) {
    return new Date(0);
  }
  // If the timestamp doesn't have timezone info, treat it as UTC by appending 'Z'
  const hasZone = timestamp.endsWith('Z') || timestamp.includes('+') || timestamp.includes('-', 10);
  return new Date(hasZone ? timestamp : timestamp + 'Z');
}

/** Minutes under ten keep a decimal; longer ones read as "12m 5s". */
function formatMinutes(durationMs: number): string {
  const minutes = durationMs / 60000;
  if (minutes < 10) return `${minutes.toFixed(1)}m`;
  const wholeMinutes = Math.floor(minutes);
  const seconds = Math.floor((durationMs % 60000) / 1000);
  return seconds === 0 ? `${wholeMinutes}m` : `${wholeMinutes}m ${seconds}s`;
}

function formatHours(durationMs: number): string {
  const hours = Math.floor(durationMs / 3600000);
  const minutes = Math.floor((durationMs % 3600000) / 60000);
  return minutes === 0 ? `${hours}h` : `${hours}h ${minutes}m`;
}

/** Format a duration consistently: "0s", "42s", "3.5m", "12m 5s", "2h 3m". */
export function formatDuration(durationMs: number): string {
  if (durationMs < 1000) return '0s';
  if (durationMs < 60000) return `${Math.floor(durationMs / 1000)}s`;
  if (durationMs < 3600000) return formatMinutes(durationMs);
  return formatHours(durationMs);
}

function elapsed(start: string | null | undefined, end: string | null | undefined): string {
  const durationMs = Math.max(0, parseAsUTC(end).getTime() - parseAsUTC(start).getTime());
  return formatDuration(durationMs);
}

/** The duration from the run's own created_at/completed_at, or '-'. */
export function calculateDurationFromRunTimestamps(run: Run): string {
  if (!isFinishedRun(run) || !run?.created_at || !run?.completed_at) {
    return '-';
  }
  try {
    return elapsed(run.created_at, run.completed_at);
  } catch {
    return '-';
  }
}

const COMPLETION_EVENTS = new Set(['crew_completed', 'execution_completed']);

/**
 * The duration from the first trace to the run's completion event. Using that
 * event rather than the last trace stops the duration growing as
 * post-completion traces arrive. Sorts `traces` in place, by time.
 */
export function durationFromTraces(traces: Trace[]): string {
  traces.sort((a, b) => parseAsUTC(a.created_at).getTime() - parseAsUTC(b.created_at).getTime());
  const completion = traces
    .slice()
    .reverse()
    .find(trace => COMPLETION_EVENTS.has(trace.event_type));
  // Without a completion event (a run still going) the last trace is the end.
  const end = completion || traces[traces.length - 1];
  return elapsed(traces[0].created_at, end.created_at);
}
