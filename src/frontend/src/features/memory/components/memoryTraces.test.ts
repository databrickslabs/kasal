import { describe, it, expect, vi, beforeEach } from 'vitest';
import { apiClient } from '../../../shared/api/client';
import { fetchRunMemoryTraces, MEMORY_TRACE_PAGE } from './memoryTraces';

vi.mock('../../../shared/api/client', () => ({ apiClient: { get: vi.fn() } }));
const mockedGet = vi.mocked(apiClient.get);

const rows = (n: number) => Array.from({ length: n }, (_, i) => ({ event_type: 'memory_write', output: i }));

beforeEach(() => mockedGet.mockReset());

describe('fetchRunMemoryTraces', () => {
  it('reads every memory_* row a page at a time', async () => {
    mockedGet
      .mockResolvedValueOnce({ data: { traces: rows(MEMORY_TRACE_PAGE) } } as never)
      .mockResolvedValueOnce({ data: { traces: rows(120) } } as never);

    const out = await fetchRunMemoryTraces('job-1');

    expect(out).toHaveLength(MEMORY_TRACE_PAGE + 120);
    expect(mockedGet).toHaveBeenCalledTimes(2);
    expect(mockedGet).toHaveBeenNthCalledWith(1, '/traces/job/job-1', {
      params: { limit: MEMORY_TRACE_PAGE, offset: 0, event_type_prefix: 'memory_' },
    });
    expect(mockedGet).toHaveBeenNthCalledWith(2, '/traces/job/job-1', {
      params: { limit: MEMORY_TRACE_PAGE, offset: MEMORY_TRACE_PAGE, event_type_prefix: 'memory_' },
    });
  });

  it('stops reading once the caller is gone', async () => {
    let cancelled = false;
    mockedGet.mockImplementation(async () => {
      cancelled = true;
      return { data: { traces: rows(MEMORY_TRACE_PAGE) } } as never;
    });
    await fetchRunMemoryTraces('job-2', () => cancelled);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });

  it('stops at the old 15000-row ceiling', async () => {
    mockedGet.mockResolvedValue({ data: { traces: rows(MEMORY_TRACE_PAGE) } } as never);
    const out = await fetchRunMemoryTraces('job-3');
    expect(out).toHaveLength(15000);
    expect(mockedGet).toHaveBeenCalledTimes(30);
  });
});
