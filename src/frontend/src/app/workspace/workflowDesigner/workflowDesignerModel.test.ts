import { describe, it, expect } from 'vitest';
import type { Connection, Edge, Node } from 'reactflow';
import {
  canvasHasRunnableNodes,
  finishedStatus,
  idsKey,
  isFlowRun,
  mergedConvergentEdges,
  newFlowEdge,
  runToRestore,
} from './workflowDesignerModel';

const connection = (source: string, target: string, handles: Partial<Connection> = {}): Connection => ({
  source,
  target,
  sourceHandle: null,
  targetHandle: null,
  ...handles,
});

const edge = (source: string, target: string, extra: Partial<Edge> = {}): Edge => ({
  id: `${source}-${target}`,
  source,
  target,
  ...extra,
});

const node = (id: string, type?: string): Node => ({ id, type, position: { x: 0, y: 0 }, data: {} });

describe('idsKey', () => {
  it('ignores order', () => {
    expect(idsKey([{ id: 'b' }, { id: 'a' }])).toBe(idsKey([{ id: 'a' }, { id: 'b' }]));
  });

  it('is empty for no items', () => {
    expect(idsKey([])).toBe('');
  });
});

describe('newFlowEdge', () => {
  it('defaults the handles and marks the edge unconfigured', () => {
    expect(newFlowEdge(connection('a', 'b'))).toEqual({
      id: 'a-b',
      source: 'a',
      target: 'b',
      sourceHandle: 'bottom',
      targetHandle: 'top',
      type: 'crewEdge',
      animated: true,
      style: { stroke: '#ff9800', strokeWidth: 2 },
      data: { listenToTaskIds: [], targetTaskIds: [] },
    });
  });

  it('keeps the handles the connection names', () => {
    const result = newFlowEdge(connection('a', 'b', { sourceHandle: 'right', targetHandle: 'left' }));
    expect(result.sourceHandle).toBe('right');
    expect(result.targetHandle).toBe('left');
  });
});

describe('mergedConvergentEdges', () => {
  const existing = [
    edge('a', 't', { sourceHandle: 'right', targetHandle: 'left', data: { listenToTaskIds: ['x'], label: 'kept' } }),
    edge('c', 'other'),
  ];

  it('replaces every edge into the target with one edge per source', () => {
    const result = mergedConvergentEdges(existing, connection('b', 't'));
    expect(result.map(e => e.id)).toEqual(['c-other', 'merge-group-a-b-t-a', 'merge-group-a-b-t-b']);
  });

  it('shares the first edge data and marks only the last edge of the group', () => {
    const [, first, last] = mergedConvergentEdges(existing, connection('b', 't'));
    expect(first.data).toEqual({
      listenToTaskIds: ['x'],
      targetTaskIds: [],
      label: 'kept',
      mergeGroupId: 'merge-group-a-b-t',
      isMerged: true,
      mergeGroupSize: 2,
      isLastInGroup: false,
    });
    expect(last.data.isLastInGroup).toBe(true);
  });

  it('keeps existing handles and falls back for the new source', () => {
    const [, first, last] = mergedConvergentEdges(existing, connection('b', 't'));
    expect(first.sourceHandle).toBe('right');
    expect(last.sourceHandle).toBe('bottom');
    expect(last.targetHandle).toBe('left');
  });

  it('does not duplicate a source that is already connected', () => {
    const result = mergedConvergentEdges(existing, connection('a', 't'));
    expect(result.filter(e => e.target === 't')).toHaveLength(1);
  });
});

describe('canvasHasRunnableNodes', () => {
  it.each([
    [true, [node('f', 'crewNode')], [], true],
    [true, [node('f', 'agentNode')], [node('a', 'agentNode')], false],
    [false, [], [node('a', 'taskNode')], true],
    [false, [], [node('m', 'managerNode')], true],
    [false, [node('f', 'crewNode')], [node('x')], false],
  ])('flow canvas %s → %s', (areFlowsVisible, flowNodes, nodes, expected) => {
    expect(canvasHasRunnableNodes(areFlowsVisible, flowNodes, nodes)).toBe(expected);
  });
});

describe('finishedStatus and isFlowRun', () => {
  it.each([
    ['COMPLETED', 'completed'],
    ['failed', 'failed'],
    ['running', null],
    ['queued', null],
  ])('%s → %s', (status, expected) => {
    expect(finishedStatus(status)).toBe(expected);
  });

  it.each([
    [{ job_id: '1', status: 'x', execution_type: 'flow' }, true],
    [{ job_id: '1', status: 'x', run_name: 'My Flow run' }, true],
    [{ job_id: '1', status: 'x', execution_type: 'crew', run_name: 'crew run' }, false],
    [{ job_id: '1', status: 'x' }, false],
  ])('isFlowRun(%o) → %s', (run, expected) => {
    expect(isFlowRun(run)).toBe(expected);
  });
});

describe('runToRestore', () => {
  it('is null for an empty history', () => {
    expect(runToRestore([])).toBeNull();
  });

  it('prefers the first running or queued run', () => {
    const history = [
      { job_id: 'done', status: 'completed' },
      { job_id: 'queued', status: 'QUEUED' },
      { job_id: 'running', status: 'running' },
    ];
    expect(runToRestore(history)).toEqual({ run: history[1], running: true });
  });

  it('falls back to the most recent run when it finished', () => {
    const history = [{ job_id: 'failed', status: 'Failed' }, { job_id: 'old', status: 'completed' }];
    expect(runToRestore(history)).toEqual({ run: history[0], running: false });
  });

  it('restores nothing when the most recent run has not finished', () => {
    expect(runToRestore([{ job_id: 'stopped', status: 'cancelled' }])).toBeNull();
  });
});
