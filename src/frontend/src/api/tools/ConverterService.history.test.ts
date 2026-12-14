import { describe, it, expect, vi, beforeEach } from 'vitest';
import { ConverterService } from './ConverterService';
import { apiClient } from '../../shared/api/client';

vi.mock('../../shared/api/client', () => {
  const apiClient = { get: vi.fn() };
  return { apiClient, default: apiClient };
});

const get = vi.mocked(apiClient.get);

beforeEach(() => {
  get.mockReset();
});

describe('ConverterService history reads', () => {
  it('lists lean rows when include_output_data is false', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 5, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-1', limit: 5, include_output_data: false });

    const url = String(get.mock.calls[0][0]);
    expect(url).toContain('execution_id=run-1');
    expect(url).toContain('include_output_data=false');
  });

  it('keeps the default list request unchanged', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 20, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-2' });

    expect(String(get.mock.calls[0][0])).not.toContain('include_output_data');
  });

  it('reads outputs one row at a time and stops at the first that passes', async () => {
    get.mockImplementation(async (url: string) => {
      const id = Number(url.split('/').pop());
      return { data: { id, output_data: id === 2 ? { yaml: { a: 'x' } } : {} } };
    });

    const rows = [{ id: 1 }, { id: 2 }, { id: 3 }] as never[];
    const hit = await ConverterService.firstHistoryWithOutput(rows, (o) => Boolean(o.yaml));

    expect(hit?.id).toBe(2);
    expect(get.mock.calls.map(([u]) => u)).toEqual(['/api/converters/history/1', '/api/converters/history/2']);
  });

  it('returns undefined when no row passes', async () => {
    get.mockResolvedValue({ data: { id: 1, output_data: {} } });
    await expect(
      ConverterService.firstHistoryWithOutput([{ id: 1 }] as never[], (o) => Boolean(o.yaml)),
    ).resolves.toBeUndefined();
  });
});
