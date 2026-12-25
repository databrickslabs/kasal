import apiClient from '../../shared/api/client';
import { fetchExecutionRow } from '../../shared/api/executionRow';
import { Run, RunsResponse } from '../../types/execution/run';
import type { Trace } from '../../types/execution/trace';
import { convertExecutionItemToRun, httpStatusOf } from './runConversion';
import {
  calculateDurationFromRunTimestamps,
  durationFromTraces,
  isFinishedRun,
} from './runDuration';

export type { Run, RunsResponse };

// Add cache control constants
const CACHE_TTL = 5000; // 5 seconds cache time-to-live

// Cache for trace-based durations to avoid refetching
const durationCache = new Map<string, { duration: string; timestamp: number }>();
const DURATION_CACHE_TTL = 60000; // 1 minute cache for durations

function cachedDuration(cacheKey: string): string | undefined {
  const cached = durationCache.get(cacheKey);
  return cached && Date.now() - cached.timestamp < DURATION_CACHE_TTL ? cached.duration : undefined;
}

/** A UUID job id has its own trace route; a legacy numeric one goes by run id. */
function traceEndpointFor(run: Run): string {
  return run.job_id.includes('-') ? `/traces/job/${run.job_id}` : `/traces/execution/${run.id}`;
}

export async function calculateDurationFromTraces(run: Run): Promise<string> {
  // Only show duration for finished jobs
  if (!isFinishedRun(run)) {
    return '-';
  }
  const cacheKey = run.job_id || run.id;
  const cached = cachedDuration(cacheKey);
  if (cached !== undefined) {
    return cached;
  }

  try {
    const response = await apiClient.get<{ traces: Trace[] }>(traceEndpointFor(run));
    const traces = response.data?.traces;
    if (!traces || traces.length === 0) {
      // Fallback to using run timestamps if no traces
      return calculateDurationFromRunTimestamps(run);
    }
    const formattedDuration = durationFromTraces(traces);
    durationCache.set(cacheKey, { duration: formattedDuration, timestamp: Date.now() });
    return formattedDuration;
  } catch {
    // On error, fallback to run timestamps
    return calculateDurationFromRunTimestamps(run);
  }
}

// Synchronous fallback using run timestamps
export function calculateDuration(run: Run): string {
  return calculateDurationFromRunTimestamps(run);
}

// Interface for delete response
interface DeleteResponse {
  deleted_run_count: number;
  deleted_output_count: number;
  deleted_trace_count: number;
}

const emptyRuns = (limit?: number, offset?: number): RunsResponse => ({
  runs: [],
  total: 0,
  limit: limit || 50,
  offset: offset || 0
});

function runsQuery(limit?: number, offset?: number, updated_since?: string): string {
  const params = new URLSearchParams();
  if (limit) params.append('limit', limit.toString());
  if (offset) params.append('offset', offset.toString());
  if (updated_since) params.append('updated_since', updated_since);
  return params.toString();
}

/** The positive numeric history id of a run, if it has one. */
function numericRunId(run: Run | undefined): number | undefined {
  const parsedId = run?.id ? parseInt(run.id, 10) : NaN;
  return !isNaN(parsedId) && parsedId > 0 ? parsedId : undefined;
}

export class RunService {
  private static instance: RunService;
  private apiAvailable: boolean | null = null;
  // Add cache properties
  private runsCache: { data: RunsResponse; timestamp: number } | null = null;

  public static getInstance(): RunService {
    if (!RunService.instance) {
      RunService.instance = new RunService();
    }
    return RunService.instance;
  }

  // Check if the execution history API is available, with one retry
  private async checkApiAvailability(): Promise<boolean> {
    if (this.apiAvailable !== null) {
      return this.apiAvailable;
    }
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        await apiClient.get('/executions', {
          params: { limit: 1 },
          timeout: 5000 // 5 second timeout for better reliability
        });
        this.apiAvailable = true;
        return true;
      } catch {
        // Retry once before giving up
      }
    }
    this.apiAvailable = false;
    return false;
  }

  public async getRunByJobId(jobId: string): Promise<Run | null> {
    try {
      // Only attempt API call if available
      if (!(await this.checkApiAvailability())) {
        return null;
      }
      // Direct API endpoint by UUID. No bulk fallback on a miss: run-status
      // reconciliation polls this every 10s, and fetching 100 full rows per miss
      // costs far more than reporting "not found". All callers handle null.
      const row = await fetchExecutionRow(jobId);
      return convertExecutionItemToRun(row);
    } catch {
      return null;
    }
  }

  /**
   * The run with its full `result` and `inputs`.
   *
   * `GET /executions` returns summaries (a `result_preview`, no `result` or
   * `inputs`, so no `agents_yaml`/`tasks_yaml`); the payload lives on the detail
   * endpoint. Anything that reads those fields from a list row goes through
   * here first. A run that already came from the detail endpoint is returned
   * as is, and so is the list row when the detail cannot be fetched.
   */
  public async withPayload(run: Run): Promise<Run> {
    if (!run.job_id || run.result != null || run.inputs != null) {
      return run;
    }
    const detail = await this.getRunByJobId(run.job_id);
    if (!detail) return run;
    const defined = Object.fromEntries(
      Object.entries(detail).filter(([, value]) => value !== undefined && value !== ''),
    ) as Partial<Run>;
    return { ...run, ...defined, id: run.id };
  }

  public async getRuns(limit?: number, offset?: number, updated_since?: string): Promise<RunsResponse> {
    // Return cached data if it exists and hasn't expired
    const now = Date.now();
    if (this.runsCache && (now - this.runsCache.timestamp < CACHE_TTL)) {
      return this.runsCache.data;
    }
    // Only attempt the API call if it is available or we haven't checked yet
    if (this.apiAvailable === false) {
      return emptyRuns(limit, offset);
    }
    try {
      // Use the standard executions endpoint which respects group context from headers
      const response = await apiClient.get(`/executions?${runsQuery(limit, offset, updated_since)}`);
      this.apiAvailable = true;

      const responseData = response.data;
      const runs: Run[] = Array.isArray(responseData)
        ? responseData.map(item => convertExecutionItemToRun(item))
        : [];
      const result = { runs, total: runs.length, limit: limit || 50, offset: offset || 0 };
      this.runsCache = { data: result, timestamp: now };
      return result;
    } catch (error) {
      // Only mark the API unavailable on 404, not on server errors
      if (httpStatusOf(error) === 404) {
        this.apiAvailable = false;
      }
      return emptyRuns(limit, offset);
    }
  }


  public async deleteAllRuns(): Promise<DeleteResponse | null> {
    try {
      if (!(await this.checkApiAvailability())) {
        return null;
      }
      try {
        // Try direct DELETE first
        const response = await apiClient.delete('/executions');
        return response.data;
      } catch (error) {
        // If we get a 405 Method Not Allowed, try the history endpoint
        if (httpStatusOf(error) !== 405) throw error;
        const historyResponse = await apiClient.delete('/executions/history');
        return historyResponse.data;
      }
    } catch {
      return null;
    }
  }

  /**
   * Delete one run by job id. On a 500 from the job-id route, fall back to the
   * numeric history route; any other failure gives up.
   *
   * The 500 fallback used to try `DELETE /executions/history?job_id=…` first.
   * That path is the delete-ALL route, which never read `job_id`: on a backend
   * that predates its 400 guard it wiped the whole run history to delete one run.
   */
  public async deleteRun(runId: string): Promise<DeleteResponse | null> {
    try {
      if (!(await this.checkApiAvailability())) {
        return null;
      }
      try {
        const response = await apiClient.delete(`/executions/${runId}`);
        return response.data;
      } catch (directError: unknown) {
        if (httpStatusOf(directError) !== 500) throw directError;
      }
      return await this.deleteRunByHistoryId(runId);
    } catch {
      return null;
    }
  }

  /** Delete a run through the numeric history id its list row carries. */
  private async deleteRunByHistoryId(runId: string): Promise<DeleteResponse> {
    const runs = await this.getRuns(100, 0);
    const historyId = numericRunId(runs.runs.find(r => r.job_id === runId));
    if (historyId === undefined) {
      throw new Error(`Could not find a valid way to delete run with job_id ${runId}`);
    }
    const historyResponse = await apiClient.delete(`/executions/history/${historyId}`);
    return historyResponse.data;
  }

  // Add a method to invalidate the cache when we know data has changed
  public invalidateRunsCache(): void {
    this.runsCache = null;
  }

  /**
   * Update the result data for an execution by job_id.
   * Used by the Config Editor to persist edited pipeline configs back to the DB.
   */
  public async updateExecutionResult(
    jobId: string,
    result: Record<string, unknown>
  ): Promise<{ success: boolean; job_id: string; updated_at: string }> {
    const response = await apiClient.patch<{
      success: boolean;
      job_id: string;
      updated_at: string;
    }>(`/executions/${jobId}/result`, { result });
    this.invalidateRunsCache();
    return response.data;
  }

}

export const runService = RunService.getInstance();
