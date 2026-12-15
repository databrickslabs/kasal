import { getClient } from './client';
import { Execution, ExecutionConfig } from '../types/execution';
import { shareInFlight } from '../../../shared/api/inFlight';
import { executionRowKey } from '../../../shared/api/executionRow';

export async function createExecution(
  config: ExecutionConfig
): Promise<Execution> {
  const response = await getClient().post<Execution>('/executions', config);
  return response.data;
}

export async function listExecutions(limit = 20): Promise<Execution[]> {
  const response = await getClient().get<Execution[]>('/executions', {
    params: { limit },
  });
  return response.data;
}

export async function getExecutionStatus(id: string): Promise<Execution> {
  const response = await getClient().get<Execution>(
    `/executions/${id}/status`
  );
  return response.data;
}

/**
 * Fetch a single execution INCLUDING its full `result` (the crew output that
 * holds the rendered deliverable). Unlike `getExecutionStatus` (/status, which
 * omits the result), this hits /executions/{id}. Used to derive the chat
 * preview on demand from the stored result instead of a separate preview copy.
 */
export interface GetExecutionOptions {
  /** false omits the (possibly multi-MB) result; the row comes back with result null. */
  includeResult?: boolean;
  signal?: AbortSignal;
}

/**
 * Concurrent callers for the same run and the same shape share one request
 * (see shared/api/inFlight). Lean and full reads use different keys so a
 * status-only poll never answers a caller that needs the result.
 */
export function getExecution(id: string, options: GetExecutionOptions = {}): Promise<Execution> {
  const includeResult = options.includeResult !== false;
  return shareInFlight(
    executionRowKey(id, includeResult),
    async () => {
      const url = `/executions/${id}`;
      const response = includeResult
        ? await getClient().get<Execution>(url)
        : await getClient().get<Execution>(url, { params: { include_result: false } });
      return response.data;
    },
    options.signal,
  );
}

export async function stopExecution(id: string): Promise<void> {
  await getClient().post(`/executions/${id}/stop`, {
    stop_type: 'graceful',
    reason: 'Stopped by user',
    preserve_partial_results: true,
  });
}

/** A raw execution trace row (the durable per-step record persisted by the
 *  backend). Shape mirrors what the SSE `onTrace` data carries, so it can run
 *  through the SAME buildTraceEntry mapping. */
export interface ExecutionTrace {
  id: number;
  event_type?: string;
  event_source?: string;
  output?: unknown;
  trace_metadata?: unknown;
  created_at?: string;
  [key: string]: unknown;
}

const TRACE_PAGE_SIZE = 500;
/** Runaway-loop guard; mirrors the backend's own hard cap on `limit`. */
const TRACE_FETCH_MAX = 15000;

/** Trace text kept per row for the activity timeline; the timeline draws labels
 *  from it, and a row is fetched whole by id when it is opened. Matches
 *  TraceService's list preview. */
export const TIMELINE_PREVIEW_CHARS = 2000;

export interface JobTraceOptions {
  /** Only rows with an id above this (the incremental cursor a live poll uses). */
  sinceId?: number;
  /** Trim each row's long text server-side (see TIMELINE_PREVIEW_CHARS). */
  previewChars?: number;
}

/**
 * Fetch the persisted traces for a run by job id. The run activity (the
 * "thinking" stream) can always be rebuilt from these, so a refresh restores the
 * tool context even if the live per-message copy was lost.
 *
 * Pages through explicitly: a bare GET uses the backend default limit of 100,
 * which silently truncated the restored activity timeline for long runs. With
 * no options the request is exactly the full-history read; a live timeline
 * passes `sinceId` (new rows only) and `previewChars` (bounded rows).
 */
export async function getJobTraces(
  jobId: string,
  options: JobTraceOptions = {},
): Promise<ExecutionTrace[]> {
  const all: ExecutionTrace[] = [];
  const extra: Record<string, number> = {};
  if (options.sinceId) extra.since_id = options.sinceId;
  if (options.previewChars) extra.preview_chars = options.previewChars;
  for (let offset = 0; offset < TRACE_FETCH_MAX; offset += TRACE_PAGE_SIZE) {
    const response = await getClient().get<{ traces: ExecutionTrace[] }>(
      `/traces/job/${jobId}`,
      { params: { limit: TRACE_PAGE_SIZE, offset, ...extra } },
    );
    const page = response.data?.traces || [];
    all.push(...page);
    if (page.length < TRACE_PAGE_SIZE) break;
  }
  return all;
}
