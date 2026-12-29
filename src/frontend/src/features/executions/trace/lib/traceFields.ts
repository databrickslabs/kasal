/**
 * Field extraction shared by every trace event processor.
 *
 * A trace row carries the same fact in different places depending on which path
 * wrote it (the OTel bridge for crews and flows, the chat path's own rows), so
 * every reader goes through these instead of poking at `trace_metadata`,
 * `extra_data` or `output` directly.
 */

import type { Trace } from '../../../../types/execution/trace';

/**
 * Parse trace_metadata safely from trace
 */
export function parseTraceMetadata(trace: Trace): Record<string, unknown> | null {
  if (!trace.trace_metadata) return null;
  if (typeof trace.trace_metadata === 'string') {
    try {
      return JSON.parse(trace.trace_metadata);
    } catch {
      return null;
    }
  }
  if (typeof trace.trace_metadata === 'object') {
    return trace.trace_metadata as Record<string, unknown>;
  }
  return null;
}

/**
 * Is this LLM row the memory layer labelling the record it is saving?
 *
 * The engine stamps `llm_purpose` on LLM calls raised from inside a memory
 * save. Those run after their task has completed, so without the marker the
 * timeline shows the agent apparently still working past "Task Completed".
 */
export function isMemoryLabelling(metadata: Record<string, unknown> | null): boolean {
  return metadata?.llm_purpose === 'memory_labelling';
}

/** The recall query a memory_retrieval trace carries (trace_metadata or output.extra_data). */
export function memoryQuery(
  metadata: Record<string, unknown> | null | undefined,
  extra: Record<string, unknown> | null | undefined,
): string {
  const q = metadata?.query ?? extra?.query;
  return typeof q === 'string' ? q.replace(/\s+/g, ' ').trim() : '';
}

const QUERY_CLIP = 80;
export const clipQuery = (q: string): string =>
  q.length > QUERY_CLIP ? `${q.slice(0, QUERY_CLIP)}…` : q;

/**
 * Extract extra_data from output or trace
 */
export function extractExtraData(trace: Trace): Record<string, unknown> | undefined {
  // Check output.extra_data first
  if (trace.output && typeof trace.output === 'object' && 'extra_data' in trace.output) {
    return (trace.output as Record<string, unknown>).extra_data as Record<string, unknown>;
  }
  // Then trace-level extra_data
  if (trace.extra_data && typeof trace.extra_data === 'object') {
    return trace.extra_data as Record<string, unknown>;
  }
  return undefined;
}

/**
 * Extract output as a string
 */
export function extractOutputStr(trace: Trace): string {
  if (!trace.output) return '';
  if (typeof trace.output === 'string') return trace.output;
  if (typeof trace.output === 'object' && 'content' in trace.output) {
    return String((trace.output as Record<string, unknown>).content || '');
  }
  return '';
}

/**
 * Extract content for display (unwrap output.content)
 */
export function extractOutputForDisplay(output: unknown): string | Record<string, unknown> | undefined {
  if (!output) return undefined;
  if (typeof output !== 'object') return String(output);
  if ('content' in output) {
    const content = output.content;
    if (typeof content === 'string') return content;
    if (typeof content === 'object' && content !== null) return content as Record<string, unknown>;
  }
  return output as Record<string, unknown>;
}

/**
 * Extract tool name from event_context
 */
/** The tool an `event_context` of `tool:<name>` names, or null when it names none. */
export function contextToolName(trace: Trace): string | null {
  if (trace.event_context && trace.event_context.startsWith('tool:')) {
    return trace.event_context.substring(5);
  }
  return null;
}

export function extractToolName(trace: Trace): string {
  const fromContext = contextToolName(trace);
  if (fromContext !== null) {
    return fromContext;
  }
  // Check output.extra_data.tool_name (OTel bridge stores it there)
  const toolName = getField(trace, 'tool_name') as string | undefined;
  if (toolName) {
    return toolName;
  }
  return 'Tool';
}

/**
 * Was this call answered from an earlier run's recording?
 *
 * Three places to look, because the two paths write the row differently: the
 * crew and flow paths go through the OTel bridge, which lands the flag in
 * `trace_metadata` and `extra_data`; the chat path builds its own row and puts
 * it at the top level of `output`. Missing that last case is why a chat call
 * that WAS replayed — `from_cache: true`, 0 ms, no API call — still rendered
 * as an ordinary tool row.
 */
export function isFromCache(trace: Trace): boolean {
  if (getField(trace, 'from_cache')) return true;
  const output = trace.output;
  return Boolean(
    output &&
      typeof output === 'object' &&
      (output as Record<string, unknown>).from_cache,
  );
}

/**
 * Get a field from trace_metadata, falling back to extra_data
 */
export function getField(trace: Trace, field: string): unknown {
  const metadata = parseTraceMetadata(trace);
  if (metadata && metadata[field] !== undefined) return metadata[field];
  const extra = extractExtraData(trace);
  if (extra && extra[field] !== undefined) return extra[field];
  return undefined;
}

/**
 * Extract memory type from trace
 */
export function extractMemoryType(trace: Trace): string {
  const metadata = parseTraceMetadata(trace);
  if (metadata?.memory_type && metadata.memory_type !== 'memory') {
    return metadata.memory_type as string;
  }
  const extra = extractExtraData(trace);
  if (extra?.memory_type && extra.memory_type !== 'memory') {
    return extra.memory_type as string;
  }
  if (trace.event_context) {
    const match = trace.event_context.match(/(?:saved_|saving_|retrieved_|memory_query\[)(\w+)/);
    if (match) return match[1];
  }
  return 'memory';
}

/**
 * Format memory type for display
 */
export function formatMemoryType(type: string): string {
  if (type === 'short_term') return 'Short-Term Memory';
  if (type === 'long_term') return 'Long-Term Memory';
  if (type === 'entity') return 'Entity Memory';
  return type;
}
