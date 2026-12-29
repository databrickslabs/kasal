/**
 * Memory and knowledge rows: reads, writes, context retrieval and backend errors.
 */

import type { Trace } from '../../../../types/execution/trace';
import {
  clipQuery,
  extractExtraData,
  extractMemoryType,
  formatMemoryType,
  memoryQuery,
  parseTraceMetadata,
} from './traceFields';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';

/** The noun a memory row without an explicit operation gets from its event context. */
function memoryContextNoun(eventContext: string | undefined | null): string {
  if (!eventContext) return 'Operation';
  if (eventContext.includes('query')) return 'Query';
  if (eventContext.includes('sav')) return 'Save';
  return 'Operation';
}

/** Build a memory_operation description from the available info. */
function memoryOperationDescription(trace: Trace, memoryType: string, operation: string): string {
  if (operation && memoryType) {
    const opLabel = operation.includes('query') || operation.includes('retriev') ? 'Read' : 'Write';
    return `Memory ${opLabel} (${memoryType})`;
  }
  const noun = memoryContextNoun(trace.event_context);
  return memoryType ? `Memory ${noun} (${memoryType})` : `Memory ${noun}`;
}

/** The memory type for a row label, or '' for the generic "memory". */
function memoryTypeLabel(trace: Trace): string {
  const memoryType = extractMemoryType(trace);
  return memoryType !== 'memory' ? formatMemoryType(memoryType) : '';
}

/** A metadata field, falling back to extra_data when it is unset or empty. */
function stringField(
  metadata: Record<string, unknown> | null,
  extra: Record<string, unknown> | undefined,
  name: string,
): string {
  return (metadata?.[name] as string) || (extra?.[name] as string) || '';
}

/** The memory read row: type, result count and the query it ran. */
function memoryRetrievalDescription(
  trace: Trace,
  metadata: Record<string, unknown> | null,
  extra: Record<string, unknown> | undefined,
): string {
  const formattedType = memoryTypeLabel(trace);
  const resultsCount = (metadata?.results_count as number) || (extra?.results_count as number) || 0;

  let description = formattedType ? `Memory Read (${formattedType})` : 'Memory Read';
  if (resultsCount > 0) {
    description += ` — ${resultsCount} results`;
  }
  // The query the recall ran against the store — on the row itself, so a
  // reader sees WHAT was asked without opening the detail panel (which
  // shows it in full). Same key on every path: the crew/flow bridge and the
  // chat handlers both stamp `query`.
  const query = memoryQuery(metadata, extra);
  if (query) {
    description += ` · "${clipQuery(query)}"`;
  }
  return description;
}

/** What the timeline says about a missing or still-provisioning index. */
const BACKEND_ERROR_LABELS = new Map<string, string>([
  ['missing_indexes', '⚠️ Databricks Indexes Not Found'],
  ['provisioning_indexes', '⏳ Databricks Indexes Still Provisioning'],
]);

export const MEMORY_EVENT_PROCESSORS: EventProcessorRegistry = {
  // Memory Write Started - skip
  memory_write_started: (): ProcessedEvent | null => null,

  // Memory Retrieval Started - skip
  memory_retrieval_started: (): ProcessedEvent | null => null,

  // Memory Write
  memory_write: (trace: Trace): ProcessedEvent => {
    const formattedType = memoryTypeLabel(trace);
    const saveTime = parseTraceMetadata(trace)?.save_time_ms as number | undefined;
    const description = formattedType
      ? `Memory Write (${formattedType})`
      : 'Memory Write';
    return { type: 'memory_write', description, durationMs: saveTime };
  },

  // Memory Retrieval
  memory_retrieval: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const queryTime = (metadata?.query_time_ms as number) || (metadata?.retrieval_time_ms as number);
    return {
      type: 'memory_retrieval',
      description: memoryRetrievalDescription(trace, metadata, extractExtraData(trace)),
      durationMs: queryTime,
    };
  },

  // Memory Retrieval Completed - aggregated memory context
  memory_retrieval_completed: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const retrievalTime = (metadata?.retrieval_time_ms as number) || (extra?.retrieval_time_ms as number);
    return { type: 'memory_context', description: 'Memory Context Retrieved', durationMs: retrievalTime };
  },

  // Memory Context Retrieved
  memory_context_retrieved: (trace: Trace): ProcessedEvent => {
    const extra = extractExtraData(trace);
    const contentLength = (extra?.content_length as number) || 0;

    const description = contentLength > 0
      ? `Memory Context Retrieved (${contentLength} chars)`
      : 'Memory Context Retrieved';

    return { type: 'memory_context', description };
  },

  // Memory Operation
  memory_operation: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const memoryType = stringField(metadata, extra, 'memory_type');
    const operation = stringField(metadata, extra, 'operation');

    return {
      type: 'memory_operation',
      description: memoryOperationDescription(trace, memoryType, operation),
    };
  },

  // Memory Backend Error. Only trace_metadata's title is read: the old fallback
  // to extra_data.title sat behind a check that could never be true.
  memory_backend_error: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const errorType = stringField(metadata, extractExtraData(trace), 'error_type');
    const title = (metadata?.title as string) || 'Memory Backend Error';

    // Provide descriptive message based on error type
    return { type: 'memory_backend_error', description: BACKEND_ERROR_LABELS.get(errorType) ?? title };
  },

  // Knowledge Operation
  knowledge_operation: (): ProcessedEvent => {
    return { type: 'knowledge_operation', description: 'Knowledge Operation' };
  },

  // Knowledge Retrieval Started - skip
  knowledge_retrieval_started: (): ProcessedEvent | null => null,
};
