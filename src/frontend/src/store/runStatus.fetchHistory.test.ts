/**
 * Unit tests for the runStatus store's fetchInitialRunHistory: populating
 * runHistory from the API, group filtering, loading/error state, and how
 * placeholder runs created over SSE are merged with the API response.
 */
import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import { useRunStatusStore } from './runStatus';
import { ExtendedRun } from '../types/execution/run';
import { resetRunStatusStore } from './runStatus.testUtils';

// Mock the runService used by fetchInitialRunHistory
vi.mock('../api/execution/ExecutionHistoryService', () => ({
  runService: {
    getRuns: vi.fn(),
    invalidateRunsCache: vi.fn(),
    withPayload: vi.fn(),
  },
}));

import { runService } from '../api/execution/ExecutionHistoryService';

beforeEach(() => {
  resetRunStatusStore();
  // Clear any mocked function state
  vi.clearAllMocks();
});

afterEach(() => {
  vi.restoreAllMocks();
});

const mockGetRuns = runService.getRuns as ReturnType<typeof vi.fn>;

describe('fetchInitialRunHistory', () => {
  it('should populate runHistory from API response', async () => {
    // Set up localStorage for group filtering
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    mockGetRuns.mockResolvedValue({
      runs: [
        {
          id: '1',
          job_id: 'job-a',
          status: 'completed',
          created_at: '2024-06-01T10:00:00Z',
          updated_at: '2024-06-01T10:05:00Z',
          completed_at: '2024-06-01T10:05:00Z',
          run_name: 'Run A',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
        {
          id: '2',
          job_id: 'job-b',
          status: 'running',
          created_at: '2024-06-01T11:00:00Z',
          updated_at: '2024-06-01T11:01:00Z',
          run_name: 'Run B',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
      ],
      total: 2,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    expect(state.isLoading).toBe(false);
    expect(state.error).toBeNull();
    expect(state.runHistory).toHaveLength(2);
    expect(state.hasRunningJobs).toBe(true);

    // Running job should be in activeRuns
    expect(state.activeRuns['job-b']).toBeDefined();
    // Completed job should not be in activeRuns
    expect(state.activeRuns['job-a']).toBeUndefined();

    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — completion payload', () => {
  it('dispatches jobCompleted with the full result, not the list summary', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');
    const base = {
      id: 'job-c', job_id: 'job-c', created_at: '2024-06-01T10:00:00Z', updated_at: '2024-06-01T10:05:00Z',
      run_name: 'Run C', agents_yaml: '', tasks_yaml: '', group_id: 'group-1',
    };
    useRunStatusStore.setState({ runHistory: [{ ...base, status: 'running' }] });
    // The list row has no result; the detail does.
    mockGetRuns.mockResolvedValue({ runs: [{ ...base, status: 'completed' }], total: 1, limit: 50, offset: 0 });
    (runService.withPayload as ReturnType<typeof vi.fn>).mockImplementation(
      async (run: object) => ({ ...run, result: { content: 'the answer' } }),
    );
    const completed = new Promise<CustomEvent>(resolve =>
      window.addEventListener('jobCompleted', e => resolve(e as CustomEvent), { once: true }));

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const event = await completed;
    expect(event.detail).toEqual({ jobId: 'job-c', result: { content: 'the answer' } });
    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — group filtering', () => {
  it('should filter out runs from other groups (security)', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    mockGetRuns.mockResolvedValue({
      runs: [
        {
          id: '1',
          job_id: 'job-mine',
          status: 'completed',
          created_at: '2024-06-01T10:00:00Z',
          updated_at: '2024-06-01T10:05:00Z',
          completed_at: '2024-06-01T10:05:00Z',
          run_name: 'My Run',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
        {
          id: '2',
          job_id: 'job-other',
          status: 'completed',
          created_at: '2024-06-01T10:00:00Z',
          updated_at: '2024-06-01T10:05:00Z',
          completed_at: '2024-06-01T10:05:00Z',
          run_name: 'Other Run',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-2', // different group
        },
      ],
      total: 2,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    expect(state.runHistory).toHaveLength(1);
    expect(state.runHistory[0].job_id).toBe('job-mine');

    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — loading and errors', () => {
  it('should handle API errors gracefully', async () => {
    mockGetRuns.mockRejectedValue(new Error('Network error'));

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    expect(state.isLoading).toBe(false);
    expect(state.error).toBe('Failed to fetch run history: Network error');
    expect(state.runHistory).toHaveLength(0);
  });

  it('should set isLoading true during fetch', async () => {
    let resolvePromise: (value: unknown) => void;
    const pendingPromise = new Promise(resolve => {
      resolvePromise = resolve;
    });
    mockGetRuns.mockReturnValue(pendingPromise);

    const fetchPromise = useRunStatusStore.getState().fetchInitialRunHistory();

    // While fetching, isLoading should be true
    expect(useRunStatusStore.getState().isLoading).toBe(true);

    // Resolve the promise
    resolvePromise!({ runs: [], total: 0, limit: 50, offset: 0 });
    await fetchPromise;

    expect(useRunStatusStore.getState().isLoading).toBe(false);
  });
});

describe('fetchInitialRunHistory — running placeholders', () => {
  it('should preserve placeholder running runs not yet in API response', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    // Pre-populate store with a placeholder running run (just created via SSE)
    const placeholderRun: ExtendedRun = {
      id: 'job-placeholder',
      job_id: 'job-placeholder',
      status: 'running',
      created_at: '2024-06-01T12:00:00Z',
      updated_at: '2024-06-01T12:00:00Z',
      run_name: 'Placeholder Run',
      agents_yaml: '',
      tasks_yaml: '',
    };
    useRunStatusStore.setState({
      runHistory: [placeholderRun],
      activeRuns: { 'job-placeholder': placeholderRun },
      hasRunningJobs: true,
    });

    // API returns only an older completed run (placeholder not yet visible)
    mockGetRuns.mockResolvedValue({
      runs: [
        {
          id: '1',
          job_id: 'job-old',
          status: 'completed',
          created_at: '2024-06-01T09:00:00Z',
          updated_at: '2024-06-01T09:05:00Z',
          completed_at: '2024-06-01T09:05:00Z',
          run_name: 'Old Completed Run',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
      ],
      total: 1,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    // Should contain both the API run AND the placeholder
    expect(state.runHistory).toHaveLength(2);
    expect(state.runHistory.some(r => r.job_id === 'job-placeholder')).toBe(true);
    expect(state.runHistory.some(r => r.job_id === 'job-old')).toBe(true);
    expect(state.hasRunningJobs).toBe(true);
    expect(state.activeRuns['job-placeholder']).toBeDefined();

    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — placeholders the API already lists', () => {
  it('should not duplicate placeholder run when API includes it', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    // Pre-populate store with a placeholder running run
    const placeholderRun: ExtendedRun = {
      id: 'job-now-visible',
      job_id: 'job-now-visible',
      status: 'running',
      created_at: '2024-06-01T12:00:00Z',
      updated_at: '2024-06-01T12:00:00Z',
      run_name: 'Placeholder',
      agents_yaml: '',
      tasks_yaml: '',
    };
    useRunStatusStore.setState({
      runHistory: [placeholderRun],
      activeRuns: { 'job-now-visible': placeholderRun },
    });

    // API now includes this run (no longer a timing gap)
    mockGetRuns.mockResolvedValue({
      runs: [
        {
          id: 'job-now-visible',
          job_id: 'job-now-visible',
          status: 'running',
          created_at: '2024-06-01T12:00:00Z',
          updated_at: '2024-06-01T12:01:00Z',
          run_name: 'Visible Run',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
      ],
      total: 1,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    // Should NOT duplicate - only 1 entry
    expect(state.runHistory).toHaveLength(1);
    expect(state.runHistory[0].job_id).toBe('job-now-visible');

    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — completed placeholders', () => {
  it('should drop completed placeholder runs not in API response', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    // Pre-populate with a completed placeholder (should NOT be preserved)
    const completedPlaceholder: ExtendedRun = {
      id: 'job-done',
      job_id: 'job-done',
      status: 'completed',
      created_at: '2024-06-01T11:00:00Z',
      updated_at: '2024-06-01T11:05:00Z',
      run_name: 'Done Placeholder',
      agents_yaml: '',
      tasks_yaml: '',
    };
    useRunStatusStore.setState({ runHistory: [completedPlaceholder] });

    mockGetRuns.mockResolvedValue({
      runs: [],
      total: 0,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    // Completed placeholder should NOT be preserved
    expect(state.runHistory).toHaveLength(0);

    getItemSpy.mockRestore();
  });
});

describe('fetchInitialRunHistory — completed_at backfill', () => {
  it('should ensure completed_at is set for completed runs without it', async () => {
    const getItemSpy = vi.spyOn(Storage.prototype, 'getItem').mockReturnValue('group-1');

    mockGetRuns.mockResolvedValue({
      runs: [
        {
          id: '1',
          job_id: 'job-notime',
          status: 'completed',
          created_at: '2024-06-01T10:00:00Z',
          updated_at: '2024-06-01T10:05:00Z',
          // completed_at is intentionally missing
          run_name: 'No Time Run',
          agents_yaml: '',
          tasks_yaml: '',
          group_id: 'group-1',
        },
      ],
      total: 1,
      limit: 50,
      offset: 0,
    });

    await useRunStatusStore.getState().fetchInitialRunHistory();

    const state = useRunStatusStore.getState();
    const run = state.runHistory[0];
    expect(run.completed_at).toBeDefined();
    expect(run.completed_at).toBe('2024-06-01T10:05:00Z'); // should use updated_at

    getItemSpy.mockRestore();
  });
});
