/**
 * A run's memory_* trace rows, read page by page.
 *
 * The browser needs ALL of them (a long run's memory_write rows land last), and
 * used to ask for up to 15000 rows in one response. Pages keep each response
 * bounded and let a closed dialog stop reading part way.
 */
import { apiClient } from '../../../shared/api/client';

export interface MemoryTraceRow {
  event_type?: string;
  output?: unknown;
}

/** Rows per request. */
export const MEMORY_TRACE_PAGE = 500;
/** Runaway guard: the endpoint's old single-call ceiling, 15000 rows. */
const MAX_PAGES = 30;

export async function fetchRunMemoryTraces(
  jobId: string,
  isCancelled: () => boolean = () => false,
): Promise<MemoryTraceRow[]> {
  const rows: MemoryTraceRow[] = [];
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const resp = await apiClient.get<{ traces?: MemoryTraceRow[] }>(`/traces/job/${jobId}`, {
      params: { limit: MEMORY_TRACE_PAGE, offset: page * MEMORY_TRACE_PAGE, event_type_prefix: 'memory_' },
    });
    if (isCancelled()) return rows;
    const batch = resp.data?.traces ?? [];
    rows.push(...batch);
    if (batch.length < MEMORY_TRACE_PAGE) break;
  }
  return rows;
}
