/** What a trace event processor turns a row into, and the processor's shape. */

import type { Trace } from '../../../../types/execution/trace';

export interface ProcessedEvent {
  type: string;
  description: string;
  /** Intrinsic measured duration in ms (memory query/save time, MCP call time,
   *  ...). Kept out of the label — the timeline renders it in the shared
   *  duration column; rows without one get a derived gap-to-next instead. */
  durationMs?: number;
}

/** Turns one trace row into its timeline row, or null to leave it out. */
export type EventProcessor = (trace: Trace) => ProcessedEvent | null;

/** Processors keyed by the `event_type` they handle. */
export type EventProcessorRegistry = Record<string, EventProcessor>;
