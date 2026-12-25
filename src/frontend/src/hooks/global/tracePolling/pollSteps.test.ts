import { beforeEach, describe, expect, it, vi } from 'vitest';

const runState = { addTraces: vi.fn(), handleSSEUpdate: vi.fn() };
vi.mock('../../../store/runStatus', () => ({ useRunStatusStore: { getState: () => runState } }));

const flowState = { crewNodeStates: new Map<string, { status: string }>() };
const setFlowState = vi.fn();
vi.mock('../../../store/flowExecutionStore', () => ({
  useFlowExecutionStore: { getState: () => flowState, setState: (s: unknown) => setFlowState(s) },
}));
vi.mock('../../../store/taskExecutionStore', () => ({ useTaskExecutionStore: { getState: () => ({}) } }));
vi.mock('../../../shared/api/client', () => ({ apiClient: { get: vi.fn() } }));

import type { Trace } from '../../../types/execution/trace';
import { applyCrewNodeStates, describeRejection, publishRunStatus, publishTraceBatch } from './pollSteps';

const trace = (id: number) => ({ id }) as Trace;

beforeEach(() => {
  vi.clearAllMocks();
  flowState.crewNodeStates = new Map();
});

describe('publishTraceBatch', () => {
  it('writes the batch once and never moves the cursor backwards', () => {
    const seen: unknown[] = [];
    const listener = (event: Event) => seen.push((event as CustomEvent).detail);
    window.addEventListener('traceUpdate', listener);
    const cursor = publishTraceBatch('job-1', [trace(8), trace(3)], 5);
    window.removeEventListener('traceUpdate', listener);

    expect(cursor).toBe(8);
    expect(publishTraceBatch('job-1', [trace(2)], 8)).toBe(8);
    expect(runState.addTraces).toHaveBeenCalledWith('job-1', [trace(8), trace(3)]);
    expect(seen).toEqual([{ jobId: 'job-1', trace: trace(8) }, { jobId: 'job-1', trace: trace(3) }]);
  });
});

describe('publishRunStatus', () => {
  it('takes the result from the supplied row and everything else from the probe', () => {
    publishRunStatus('job-1', { status: 'COMPLETED', run_name: 'r' }, { result: { text: 'x' } });
    expect(runState.handleSSEUpdate).toHaveBeenCalledWith(expect.objectContaining({
      job_id: 'job-1', status: 'COMPLETED', run_name: 'r', result: { text: 'x' },
    }));
  });
});

describe('applyCrewNodeStates', () => {
  it('writes the store once, only for crews whose status changed', () => {
    flowState.crewNodeStates = new Map([['A', { status: 'running' }]]);
    applyCrewNodeStates({ A: { status: 'running', completed_count: 1 }, B: { status: 'pending' } });

    expect(setFlowState).toHaveBeenCalledTimes(1);
    const next = setFlowState.mock.calls[0][0].crewNodeStates as Map<string, { status: string }>;
    expect(next.get('A')).toEqual({ status: 'running' });
    expect(next.get('B')).toMatchObject({ status: 'pending' });
  });

  it('skips the write when nothing changed or the payload is empty', () => {
    flowState.crewNodeStates = new Map([['A', { status: 'running' }]]);
    applyCrewNodeStates({ A: { status: 'running' } });
    applyCrewNodeStates({});
    applyCrewNodeStates(null);
    expect(setFlowState).not.toHaveBeenCalled();
  });
});

describe('describeRejection', () => {
  it('reads the HTTP status and message of an axios-style rejection', () => {
    expect(describeRejection({ response: { status: 404 }, message: 'nope' })).toEqual({ httpStatus: 404, message: 'nope' });
  });

  it('tolerates rejections without a response', () => {
    expect(describeRejection(new Error('offline'))).toEqual({ httpStatus: undefined, message: 'offline' });
    expect(describeRejection({ response: null })).toEqual({ httpStatus: undefined, message: undefined });
    expect(describeRejection('boom')).toEqual({});
    expect(describeRejection(undefined)).toEqual({});
  });
});
