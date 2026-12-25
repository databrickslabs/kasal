import type { Trace } from '../../../../types/execution/trace';
import { formatDurationMs } from '../../../../utils/formatDuration';

export const formatTraceDuration = (ms: number): string => {
  // Offsets/chips deal in whole-ms timestamp deltas — show a literal zero
  // instead of the helper's "<1 ms" (which is meant for measured sub-ms times).
  if (ms <= 0) return '0 ms';
  return formatDurationMs(ms);
};

// Offset column: ONE format everywhere — seconds with one decimal ("+0.0s",
// "+7.0s", "+11.8s") so offsets line up and read as a single system.
export const formatTraceOffset = (start: Date, timestamp: Date): string => {
  const deltaSec = Math.max(0, timestamp.getTime() - start.getTime()) / 1000;
  return `+${deltaSec.toFixed(1)}s`;
};


/** Already carries a zone: trailing Z, or ±HH:MM after the time part. */
const HAS_TIMEZONE_RE = /(?:Z|[+-]\d{2}:?\d{2})$/;

/**
 * One clock for every trace row, whichever transport delivered it.
 *
 * The timeline merges two sources that disagree about timezones. Rows read from
 * the database carry NAIVE UTC ("2026-07-27T23:16:27.868") — and JavaScript
 * reads a date-time without an offset as LOCAL time. Rows delivered as live SSE
 * frames carry the engine's `datetime.now(timezone.utc)`, which serializes WITH
 * "+00:00" and is therefore read correctly.
 *
 * So the same event arrives twice, hours apart: at UTC+2 a run showed a
 * 120-minute span, a 119.8-minute gap between adjacent rows, and an order that
 * put "Task Completed" above the memory read that preceded it — the whole
 * timeline sorted into two clusters two hours apart.
 *
 * Treating a zoneless timestamp as UTC is correct for every producer here: the
 * database column is UTC, and the engine stamps UTC.
 */
export const parseTraceTime = (value: string | undefined | null): Date => {
  if (!value) return new Date(NaN);
  const iso = value.includes('T') ? value : value.replace(' ', 'T');
  return new Date(HAS_TIMEZONE_RE.test(iso) ? iso : `${iso}Z`);
};

/** Start, end and wall-clock span of `traces`, which must be sorted by time. */
export const traceSpan = (traces: Pick<Trace, 'created_at'>[]) => {
  const startTime = parseTraceTime(traces[0].created_at);
  const endTime = parseTraceTime(traces[traces.length - 1].created_at);
  return { startTime, endTime, duration: endTime.getTime() - startTime.getTime() };
};
