import { describe, it, expect, beforeEach, vi } from 'vitest';
import {
  createExecution,
  listExecutions,
  getExecutionStatus,
  getExecution,
  stopExecution,
  getJobTraces,
} from './executions';
import { getClient } from './client';
import type { Execution, ExecutionConfig } from '../types/execution';

vi.mock('./client', () => ({
  getClient: vi.fn(),
}));

const mockedGetClient = vi.mocked(getClient);

describe('ChatMode executions api', () => {
  let post: ReturnType<typeof vi.fn>;
  let get: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    post = vi.fn();
    get = vi.fn();
    mockedGetClient.mockReturnValue({ post, get } as unknown as ReturnType<typeof getClient>);
  });

  describe('createExecution', () => {
    it('POSTs to /executions with the config body and returns data', async () => {
      const config = { inputs: { foo: 'bar' } } as unknown as ExecutionConfig;
      const execution = { id: 'exec-1' } as unknown as Execution;
      post.mockResolvedValue({ data: execution });

      const result = await createExecution(config);

      expect(post).toHaveBeenCalledWith('/executions', config);
      expect(result).toBe(execution);
    });
  });

  describe('listExecutions', () => {
    it('GETs /executions with the default limit of 20', async () => {
      const executions = [{ id: 'a' }] as unknown as Execution[];
      get.mockResolvedValue({ data: executions });

      const result = await listExecutions();

      expect(get).toHaveBeenCalledWith('/executions', { params: { limit: 20 } });
      expect(result).toBe(executions);
    });

    it('GETs /executions with a custom limit', async () => {
      const executions = [{ id: 'b' }, { id: 'c' }] as unknown as Execution[];
      get.mockResolvedValue({ data: executions });

      const result = await listExecutions(5);

      expect(get).toHaveBeenCalledWith('/executions', { params: { limit: 5 } });
      expect(result).toBe(executions);
    });
  });

  describe('getExecutionStatus', () => {
    it('GETs /executions/:id/status and returns data', async () => {
      const execution = { id: 'exec-9', status: 'running' } as unknown as Execution;
      get.mockResolvedValue({ data: execution });

      const result = await getExecutionStatus('exec-9');

      expect(get).toHaveBeenCalledWith('/executions/exec-9/status');
      expect(result).toBe(execution);
    });
  });

  describe('getExecution', () => {
    it('GETs /executions/:id (full record incl. result) and returns data', async () => {
      const execution = { id: 'exec-5', result: { messages: [] } } as unknown as Execution;
      get.mockResolvedValue({ data: execution });

      const result = await getExecution('exec-5');

      expect(get).toHaveBeenCalledWith('/executions/exec-5');
      expect(result).toBe(execution);
    });

    it('asks for the lean row when includeResult is false', async () => {
      get.mockResolvedValue({ data: { id: 'exec-lean', status: 'completed', result: null } });

      await getExecution('exec-lean', { includeResult: false });

      expect(get).toHaveBeenCalledWith('/executions/exec-lean', { params: { include_result: false } });
    });

    it('sends concurrent reads of the same run as one request', async () => {
      let release!: (v: unknown) => void;
      get.mockReturnValue(new Promise((res) => { release = res; }));

      const a = getExecution('exec-dup');
      const b = getExecution('exec-dup');
      release({ data: { id: 'exec-dup' } });

      await expect(a).resolves.toEqual({ id: 'exec-dup' });
      await expect(b).resolves.toEqual({ id: 'exec-dup' });
      expect(get).toHaveBeenCalledTimes(1);
    });

    it('keeps lean and full reads of the same run apart', async () => {
      get.mockImplementation(async (_url: string, cfg?: unknown) => ({
        data: cfg ? { status: 'completed', result: null } : { status: 'completed', result: { big: true } },
      }));

      const [lean, full] = await Promise.all([
        getExecution('exec-mix', { includeResult: false }),
        getExecution('exec-mix'),
      ]);

      expect(get).toHaveBeenCalledTimes(2);
      expect(lean.result).toBeNull();
      expect(full.result).toEqual({ big: true });
    });
  });

  describe('stopExecution', () => {
    it('POSTs to /executions/:id/stop with the graceful stop payload', async () => {
      post.mockResolvedValue({ data: undefined });

      const result = await stopExecution('exec-7');

      expect(post).toHaveBeenCalledWith('/executions/exec-7/stop', {
        stop_type: 'graceful',
        reason: 'Stopped by user',
        preserve_partial_results: true,
      });
      expect(result).toBeUndefined();
    });
  });

  describe('getJobTraces', () => {
    const trace = (id: number) => ({ id, event_type: 'tool_usage' });

    it('fetches a single short page with an explicit limit', async () => {
      get.mockResolvedValue({ data: { traces: [trace(1), trace(2)] } });

      const result = await getJobTraces('job-1');

      expect(get).toHaveBeenCalledTimes(1);
      expect(get).toHaveBeenCalledWith('/traces/job/job-1', {
        params: { limit: 500, offset: 0 },
      });
      expect(result).toHaveLength(2);
    });

    it('pages through long runs until a short page (regression: backend default limit=100 truncated restored activity)', async () => {
      const fullPage = Array.from({ length: 500 }, (_, i) => trace(i));
      const shortPage = [trace(500), trace(501)];
      get
        .mockResolvedValueOnce({ data: { traces: fullPage } })
        .mockResolvedValueOnce({ data: { traces: shortPage } });

      const result = await getJobTraces('job-long');

      expect(get).toHaveBeenCalledTimes(2);
      expect(get).toHaveBeenNthCalledWith(1, '/traces/job/job-long', {
        params: { limit: 500, offset: 0 },
      });
      expect(get).toHaveBeenNthCalledWith(2, '/traces/job/job-long', {
        params: { limit: 500, offset: 500 },
      });
      expect(result).toHaveLength(502);
    });

    it('stops at the hard cap even if the server keeps returning full pages', async () => {
      const fullPage = Array.from({ length: 500 }, (_, i) => trace(i));
      get.mockResolvedValue({ data: { traces: fullPage } });

      const result = await getJobTraces('job-runaway');

      expect(get).toHaveBeenCalledTimes(30); // 15000 / 500
      expect(result).toHaveLength(15000);
    });
  });
});

describe('getJobTraces bounded reads', () => {
  it('sends since_id and preview_chars for a live timeline poll', async () => {
    const get = vi.fn().mockResolvedValue({ data: { traces: [{ id: 9 }] } });
    mockedGetClient.mockReturnValue({ get } as unknown as ReturnType<typeof getClient>);

    await getJobTraces('job-live', { sinceId: 8, previewChars: 2000 });

    expect(get).toHaveBeenCalledWith('/traces/job/job-live', {
      params: { limit: 500, offset: 0, since_id: 8, preview_chars: 2000 },
    });
  });
});
