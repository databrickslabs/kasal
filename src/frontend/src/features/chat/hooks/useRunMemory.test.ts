import { renderHook, waitFor } from '@testing-library/react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { useRunMemory } from './useRunMemory';

const apiGet = vi.fn();
vi.mock('../../../shared/api/client', () => ({
  apiClient: { get: (...args: unknown[]) => apiGet(...args) },
}));

const memoryTrace = (id: number) => ({
  id,
  event_type: 'memory_write',
  output: { content: `saved ${id}` },
});

beforeEach(() => {
  apiGet.mockReset();
});

describe('useRunMemory run traces', () => {
  it('asks for memory rows in bounded pages with previews, and reads every page', async () => {
    const firstPage = Array.from({ length: 500 }, (_, i) => memoryTrace(i + 1));
    apiGet.mockImplementation((url: string, cfg?: { params?: Record<string, unknown> }) => {
      if (url === '/memory-backend/records') return Promise.resolve({ data: { records: [], backend: 'x' } });
      if (url === '/memory-backend/graph') return Promise.resolve({ data: null });
      const offset = cfg?.params?.offset as number;
      return Promise.resolve({ data: { traces: offset === 0 ? firstPage : [memoryTrace(900)] } });
    });

    const { result } = renderHook(() => useRunMemory('run-1'));
    await waitFor(() => expect(result.current.loading).toBe(false));

    const traceCalls = apiGet.mock.calls.filter(([url]) => url === '/traces/job/run-1');
    expect(traceCalls).toHaveLength(2);
    for (const [, cfg] of traceCalls) {
      expect(cfg.params).toMatchObject({ limit: 500, event_type_prefix: 'memory_', preview_chars: 20000 });
    }
    expect(traceCalls[1][1].params.offset).toBe(500);
  });
});
