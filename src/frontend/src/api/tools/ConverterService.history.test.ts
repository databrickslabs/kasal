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

const bytesOf = (value: unknown) => new TextEncoder().encode(JSON.stringify(value)).length;

describe('ConverterService history list', () => {
  it('lists lean rows by default', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 20, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-2' });

    expect(String(get.mock.calls[0][0])).toContain('include_output_data=false');
  });

  it('lists lean rows when include_output_data is false', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 5, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-1', limit: 5, include_output_data: false });

    const url = String(get.mock.calls[0][0]);
    expect(url).toContain('execution_id=run-1');
    expect(url).toContain('include_output_data=false');
  });

  it('includes output only when a caller asks for it', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 5, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-3', include_output_data: true });

    expect(String(get.mock.calls[0][0])).not.toContain('include_output_data');
  });

  it('shares an identical list read made again within the window', async () => {
    get.mockResolvedValue({ data: { history: [], count: 0, limit: 20, offset: 0 } });

    await ConverterService.listHistory({ execution_id: 'run-4' });
    await ConverterService.listHistory({ execution_id: 'run-4' });

    expect(get).toHaveBeenCalledTimes(1);
  });
});

describe('ConverterService.getLatestHistoryWithOutput', () => {
  it('asks for the newest row with the requested keys in one request', async () => {
    get.mockResolvedValue({ data: { id: 9, output_data: { yaml: { a: 'x' } } } });

    const row = await ConverterService.getLatestHistoryWithOutput({
      execution_id: 'run-9',
      target_format: 'uc_metrics',
      has_output: ['yaml'],
      output_fields: ['yaml', 'sql'],
    });

    expect(get).toHaveBeenCalledTimes(1);
    const url = String(get.mock.calls[0][0]);
    expect(url.startsWith('/api/converters/history/latest-with-output?')).toBe(true);
    const params = new URLSearchParams(url.split('?')[1]);
    expect(params.get('execution_id')).toBe('run-9');
    expect(params.get('target_format')).toBe('uc_metrics');
    expect(params.get('has_output')).toBe('yaml');
    expect(params.get('output_fields')).toBe('yaml,sql');
    expect(row?.id).toBe(9);
  });

  it('omits the optional parameters it was not given', async () => {
    get.mockResolvedValue({ data: { id: 1, output_data: {} } });

    await ConverterService.getLatestHistoryWithOutput({ execution_id: 'run-1' });

    const params = new URLSearchParams(String(get.mock.calls[0][0]).split('?')[1]);
    expect([...params.keys()]).toEqual(['execution_id']);
  });

  it('returns undefined when the server finds no qualifying row', async () => {
    get.mockResolvedValue({ data: null });

    await expect(
      ConverterService.getLatestHistoryWithOutput({ execution_id: 'run-1', has_output: ['yaml'] }),
    ).resolves.toBeUndefined();
  });

  it('sends one request and returns only the projected output, not the full row', async () => {
    // Before this change a caller listed the run and read each row by id, newest
    // first, until one had output: on a live run that downloaded 2.6 MB rows
    // (ids 2, 3, 23, 17) and 14 lists at ~414 KB each per page load. The new call
    // is one request, and output_fields keeps only the YAML the viewer needs.
    const yaml = { mv_otc: 'version: 1.1\n' + 'measures:\n'.repeat(40000) };
    const sql = { mv_otc: 'CREATE VIEW v AS SELECT ' + 'x'.repeat(200000) };
    const input = { measures: [{ dax: 'SUM(t[a])' }], other: 'z'.repeat(300000) };
    const fullRow = { id: 7, input_data: input, output_data: { yaml, sql, stats: { n: 1 } } };
    // What the server returns for output_fields=yaml and include_input_data=false.
    const projectedRow = { id: 7, input_data: null, output_data: { yaml } };
    get.mockResolvedValue({ data: projectedRow });

    const row = await ConverterService.getLatestHistoryWithOutput({
      execution_id: 'run-7',
      target_format: 'uc_metrics',
      has_output: ['yaml'],
      output_fields: ['yaml'],
      include_input_data: false,
    });

    expect(get).toHaveBeenCalledTimes(1);
    expect(Object.keys(row?.output_data ?? {})).toEqual(['yaml']);
    // The projected row is the YAML plus a small envelope; the full row also
    // carried the SQL and the input measures.
    expect(bytesOf(row)).toBeLessThan(bytesOf(yaml) + 1024);
    expect(bytesOf(fullRow) - bytesOf(row)).toBeGreaterThanOrEqual(
      bytesOf(sql) + bytesOf(input) - 1024,
    );
  });

  it('asks for only the named input keys, and omits input when told to', async () => {
    get.mockResolvedValue({ data: { id: 4, input_data: { measures: [] }, output_data: {} } });

    await ConverterService.getLatestHistoryWithOutput({
      execution_id: 'run-4',
      target_format: 'pipeline_config',
      input_fields: ['measures'],
    });
    await ConverterService.getLatestHistoryWithOutput({
      execution_id: 'run-5',
      include_input_data: false,
    });

    const first = new URLSearchParams(String(get.mock.calls[0][0]).split('?')[1]);
    const second = new URLSearchParams(String(get.mock.calls[1][0]).split('?')[1]);
    expect(first.get('input_fields')).toBe('measures');
    expect(first.has('include_input_data')).toBe(false);
    expect(second.get('include_input_data')).toBe('false');
  });

  it('reuses an identical read made again within the window', async () => {
    get.mockResolvedValue({ data: { id: 3, output_data: { yaml: { a: 'x' } } } });

    await ConverterService.getLatestHistoryWithOutput({ execution_id: 'run-3', has_output: ['yaml'] });
    const again = await ConverterService.getLatestHistoryWithOutput({
      execution_id: 'run-3',
      has_output: ['yaml'],
    });

    expect(get).toHaveBeenCalledTimes(1);
    expect(again?.id).toBe(3);
  });
});
