import { renderHook, waitFor, act } from '@testing-library/react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { useRunTimeline } from './useRunTimeline';

const getJobTraces = vi.fn();
vi.mock('../api/executions', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../api/executions')>()),
  getJobTraces: (...args: unknown[]) => getJobTraces(...args),
}));

vi.mock('../../executions/trace/lib/processTraces', () => ({
  processTraces: (rows: unknown[]) => ({ count: rows.length }),
}));

beforeEach(() => {
  getJobTraces.mockReset();
});

describe('useRunTimeline live polling', () => {
  it('asks only for rows after the last id it already holds', async () => {
    getJobTraces
      .mockResolvedValueOnce([{ id: 1 }, { id: 2 }])
      .mockResolvedValueOnce([{ id: 3 }]);

    const { result } = renderHook(() => useRunTimeline('job-t', true));
    await waitFor(() => expect(result.current.processed).toEqual({ count: 2 }));

    await act(async () => {
      await new Promise((r) => setTimeout(r, 3100));
    });
    await waitFor(() => expect(result.current.processed).toEqual({ count: 3 }), { timeout: 4000 });

    expect(getJobTraces.mock.calls[0][1]).toEqual({ sinceId: 0, previewChars: 2000 });
    expect(getJobTraces.mock.calls[1][1]).toEqual({ sinceId: 2, previewChars: 2000 });
  }, 10000);
});
