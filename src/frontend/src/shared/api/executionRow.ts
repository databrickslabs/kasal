/**
 * GET /executions/{id} for callers outside the chat feature.
 *
 * The row's `result` is the run's whole deliverable and can be megabytes, so
 * callers that only read status or error pass `includeResult: false`. Every
 * caller goes through shareInFlight, so concurrent reads of the same run and
 * shape collapse into one request.
 */
import { apiClient } from './client';
import { shareInFlight } from './inFlight';

export interface ExecutionRowOptions {
  /** Default true. false returns the row with `result: null`. */
  includeResult?: boolean;
  /** Stops THIS caller waiting; the shared request keeps running for the others. */
  signal?: AbortSignal;
  timeout?: number;
}

export function executionRowKey(id: string, includeResult: boolean): string {
  return `execution:${id}:${includeResult ? 'full' : 'lean'}`;
}

export function fetchExecutionRow<T = Record<string, unknown>>(
  id: string,
  options: ExecutionRowOptions = {},
): Promise<T> {
  const includeResult = options.includeResult !== false;
  return shareInFlight(
    executionRowKey(id, includeResult),
    async () => {
      const url = `/executions/${encodeURIComponent(id)}`;
      const config = {
        ...(includeResult ? {} : { params: { include_result: false } }),
        ...(options.timeout ? { timeout: options.timeout } : {}),
      };
      const { data } = Object.keys(config).length
        ? await apiClient.get<T>(url, config)
        : await apiClient.get<T>(url);
      return data;
    },
    options.signal,
  );
}
