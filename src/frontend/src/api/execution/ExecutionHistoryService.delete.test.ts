/**
 * Deleting runs through RunService.
 *
 * The single-run delete used to fall back, on a 500, to
 * `DELETE /executions/history?job_id=…`. That is the delete-ALL route, which
 * never read `job_id`: on a backend without its 400 guard, deleting one run
 * wiped the whole history.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import apiClient from '../../shared/api/client';
import { RunService } from './ExecutionHistoryService';

vi.mock('../../shared/api/client', () => {
  const client = { get: vi.fn(), delete: vi.fn() };
  return { default: client, apiClient: client };
});

const api = apiClient as unknown as { get: ReturnType<typeof vi.fn>; delete: ReturnType<typeof vi.fn> };
const fail = (status: number) => Object.assign(new Error(`HTTP ${status}`), { response: { status } });

const freshService = () => new (RunService as unknown as new () => RunService)();

beforeEach(() => {
  vi.clearAllMocks();
  api.get.mockImplementation((url: string) =>
    Promise.resolve({ data: url.startsWith('/executions?') ? [{ id: 12, job_id: 'job-x' }] : [] }));
});

describe('deleteRun', () => {
  it('deletes by job id', async () => {
    api.delete.mockResolvedValue({ data: { deleted_run_count: 1 } });
    expect(await freshService().deleteRun('job-x')).toEqual({ deleted_run_count: 1 });
    expect(api.delete).toHaveBeenCalledWith('/executions/job-x');
  });

  it('never sends the delete-all route when the job-id delete fails with a 500', async () => {
    api.delete.mockImplementation((url: string) =>
      url === '/executions/job-x' ? Promise.reject(fail(500)) : Promise.resolve({ data: { deleted_run_count: 1 } }));

    expect(await freshService().deleteRun('job-x')).toEqual({ deleted_run_count: 1 });

    const urls = api.delete.mock.calls.map(call => call[0] as string);
    expect(urls).toEqual(['/executions/job-x', '/executions/history/12']);
    expect(urls.some(url => url.startsWith('/executions/history?'))).toBe(false);
  });

  it('gives up on a 500 when the run has no numeric history id', async () => {
    api.get.mockImplementation((url: string) =>
      Promise.resolve({ data: url.startsWith('/executions?') ? [{ job_id: 'job-x' }] : [] }));
    api.delete.mockRejectedValue(fail(500));
    expect(await freshService().deleteRun('job-x')).toBeNull();
    expect(api.delete).toHaveBeenCalledTimes(1);
  });

  it('gives up on any other failure', async () => {
    api.delete.mockRejectedValue(fail(404));
    expect(await freshService().deleteRun('job-x')).toBeNull();
    expect(api.delete).toHaveBeenCalledTimes(1);
  });
});

describe('deleteAllRuns', () => {
  it('falls back to the history route on a 405 only', async () => {
    api.delete.mockImplementation((url: string) =>
      url === '/executions' ? Promise.reject(fail(405)) : Promise.resolve({ data: { deleted_run_count: 4 } }));
    expect(await freshService().deleteAllRuns()).toEqual({ deleted_run_count: 4 });

    api.delete.mockReset().mockRejectedValue(fail(403));
    expect(await freshService().deleteAllRuns()).toBeNull();
    expect(api.delete).toHaveBeenCalledTimes(1);
  });

  it('does nothing when the executions API is unreachable', async () => {
    api.get.mockRejectedValue(new Error('down'));
    expect(await freshService().deleteAllRuns()).toBeNull();
    expect(api.get).toHaveBeenCalledTimes(2);
    expect(api.delete).not.toHaveBeenCalled();
  });
});
