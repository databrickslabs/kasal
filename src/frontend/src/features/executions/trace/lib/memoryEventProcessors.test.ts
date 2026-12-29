/**
 * The memory backend error row: a known error type gets its own wording, any
 * other type keeps the title the backend sent.
 */
import { describe, it, expect } from 'vitest';
import { processTraceEvent } from './traceEventProcessors';
import type { Trace } from '../../../../store/runStatus';

function backendError(metadata: Record<string, unknown>): Trace {
  return {
    id: 1,
    event_source: 'memory',
    event_context: '',
    event_type: 'memory_backend_error',
    output: null,
    created_at: '2026-12-29T12:00:00Z',
    trace_metadata: metadata,
  };
}

describe('the memory backend error row', () => {
  it('names a missing index', () => {
    expect(processTraceEvent(backendError({ error_type: 'missing_indexes' }))?.description).toBe(
      '⚠️ Databricks Indexes Not Found',
    );
  });

  it('keeps the backend title for an error type it has no wording for', () => {
    const row = backendError({ error_type: 'timeout', title: 'Lakebase timed out' });
    expect(processTraceEvent(row)?.description).toBe('Lakebase timed out');
  });

  it('does not read an object property as a label', () => {
    expect(processTraceEvent(backendError({ error_type: 'constructor' }))?.description).toBe(
      'Memory Backend Error',
    );
  });
});
