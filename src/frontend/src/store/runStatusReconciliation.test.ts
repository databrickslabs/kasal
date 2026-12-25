/**
 * The reconciliation safety net: a run the store still thinks is in flight,
 * but which the database already reports as ended, is published through
 * handleSSEUpdate so its outcome event fires.
 */
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import type { ExtendedRun, Run } from '../types/execution/run';

const getRunByJobId = vi.fn<(jobId: string) => Promise<Run | null>>();
vi.mock('../api/execution/ExecutionHistoryService', () => ({
  runService: {
    getRunByJobId: (jobId: string) => getRunByJobId(jobId),
    getRuns: vi.fn(),
    invalidateRunsCache: vi.fn(),
    withPayload: vi.fn(),
  },
}));

import { reconcileActiveRuns, startRunReconciliation } from './runStatusReconciliation';
import type { RunStatusState } from './runStatusTypes';

const run = (jobId: string, status: string, extra: Partial<Run> = {}): ExtendedRun => ({
  id: jobId,
  job_id: jobId,
  status,
  created_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:05Z',
  run_name: jobId,
  agents_yaml: '',
  tasks_yaml: '',
  ...extra,
});

const stateWith = (activeRuns: Record<string, ExtendedRun>) => {
  const handleSSEUpdate = vi.fn();
  const state = { activeRuns, handleSSEUpdate } as Partial<RunStatusState> as RunStatusState;
  return { state, get: () => state, handleSSEUpdate };
};

beforeEach(() => {
  getRunByJobId.mockReset();
  vi.spyOn(console, 'log').mockImplementation(() => undefined);
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe('reconcileActiveRuns', () => {
  it('publishes a run the database reports ended while the store says running', async () => {
    const { get, handleSSEUpdate } = stateWith({ 'job-1': run('job-1', 'running') });
    getRunByJobId.mockResolvedValue(run('job-1', 'COMPLETED', {
      result: { output: 'done' }, completed_at: '2026-01-01T00:01:00Z', group_id: 'g1',
    }));

    await reconcileActiveRuns(get);

    expect(handleSSEUpdate).toHaveBeenCalledTimes(1);
    expect(handleSSEUpdate).toHaveBeenCalledWith({
      job_id: 'job-1',
      status: 'COMPLETED',
      error: undefined,
      result: { output: 'done' },
      updated_at: '2026-01-01T00:00:05Z',
      completed_at: '2026-01-01T00:01:00Z',
      group_id: 'g1',
    });
  });

  it('leaves a run alone while the database still reports it in flight', async () => {
    const { get, handleSSEUpdate } = stateWith({ 'job-1': run('job-1', 'running') });
    getRunByJobId.mockResolvedValue(run('job-1', 'running'));

    await reconcileActiveRuns(get);

    expect(handleSSEUpdate).not.toHaveBeenCalled();
  });

  it('does not republish a run the store already holds as ended', async () => {
    const { get, handleSSEUpdate } = stateWith({ 'job-1': run('job-1', 'stopped') });
    getRunByJobId.mockResolvedValue(run('job-1', 'stopped'));

    await reconcileActiveRuns(get);

    expect(handleSSEUpdate).not.toHaveBeenCalled();
  });

  it('keeps checking the other runs when one lookup fails or misses', async () => {
    const { get, handleSSEUpdate } = stateWith({
      'job-a': run('job-a', 'running'),
      'job-b': run('job-b', 'queued'),
      'job-c': run('job-c', 'running'),
    });
    getRunByJobId.mockImplementation(async (jobId) => {
      if (jobId === 'job-a') throw new Error('network');
      if (jobId === 'job-b') return null;
      return run(jobId, 'failed', { error: 'boom' });
    });

    await reconcileActiveRuns(get);

    expect(getRunByJobId).toHaveBeenCalledTimes(3);
    expect(handleSSEUpdate).toHaveBeenCalledTimes(1);
    expect(handleSSEUpdate.mock.calls[0][0]).toMatchObject({ job_id: 'job-c', status: 'failed', error: 'boom' });
  });
});

describe('startRunReconciliation', () => {
  it('makes no request while nothing is in flight', async () => {
    vi.useFakeTimers();
    const { get } = stateWith({});
    const timer = startRunReconciliation(get, 1000);

    await vi.advanceTimersByTimeAsync(3000);

    expect(getRunByJobId).not.toHaveBeenCalled();
    clearInterval(timer);
  });

  it('never overlaps two ticks while a lookup is still pending', async () => {
    vi.useFakeTimers();
    const { get } = stateWith({ 'job-1': run('job-1', 'running') });
    let release: (value: Run | null) => void = () => undefined;
    getRunByJobId.mockImplementation(() => new Promise((resolve) => { release = resolve; }));
    const timer = startRunReconciliation(get, 1000);

    await vi.advanceTimersByTimeAsync(3500);
    expect(getRunByJobId).toHaveBeenCalledTimes(1);

    release(null);
    await vi.advanceTimersByTimeAsync(1000);
    expect(getRunByJobId).toHaveBeenCalledTimes(2);
    clearInterval(timer);
  });
});
