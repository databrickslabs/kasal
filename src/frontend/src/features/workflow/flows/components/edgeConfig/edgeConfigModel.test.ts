import { describe, expect, it } from 'vitest';
import type { Edge, Node } from 'reactflow';
import {
  buildEdgeConfig,
  DEFAULT_HITL,
  formatTimeout,
  hasRemovedRoutingField,
  idsFromKey,
  INITIAL_EDGE_FORM,
  isSaveBlocked,
  joinAdjustedLogicType,
  loadEdgeForm,
  parseTimeout,
  resolveEdgeEndpoints,
} from './edgeConfigModel';

const crewNode = (id: string, data: Record<string, unknown>): Node => ({ id, position: { x: 0, y: 0 }, data });

describe('resolveEdgeEndpoints', () => {
  const nodes = [
    crewNode('a', { crewName: 'Source', allTasks: [{ id: 't1', name: 'one' }, { id: 't2', name: 'two' }] }),
    crewNode('b', { crewName: 'Target', allTasks: [{ id: 't3', name: 'three' }] }),
  ];
  const edge = { id: 'e', source: 'a', target: 'b' } as Edge;

  it('treats a multi-task crew as a single source', () => {
    const endpoints = resolveEdgeEndpoints(edge, nodes, []);
    expect(endpoints.isJoin).toBe(false);
    expect(endpoints.finalSourceTask?.id).toBe('t2');
    expect(endpoints.sourceCrewName).toBe('Source');
    expect(idsFromKey(endpoints.sourceTaskIdsKey)).toEqual(['t1', 't2']);
    expect(idsFromKey(endpoints.targetTaskIdsKey)).toEqual(['t3']);
  });

  it('is a join when several source crews are aggregated', () => {
    const groups = [{ crewName: 'X', tasks: [{ id: 'x', name: 'x' }] }, { crewName: 'Y', tasks: [{ id: 'y', name: 'y' }] }];
    const endpoints = resolveEdgeEndpoints(edge, nodes, groups);
    expect(endpoints.isJoin).toBe(true);
    expect(endpoints.allSourceTasks.map(t => t.id)).toEqual(['x', 'y']);
    expect(endpoints.sourceCrewName).toBe('X');
  });

  it('falls back to placeholders without an edge', () => {
    const endpoints = resolveEdgeEndpoints(null, nodes, []);
    expect(endpoints.sourceNode).toBeNull();
    expect(endpoints.allSourceTasks).toEqual([]);
    expect(endpoints.sourceCrewName).toBe('the source crew');
  });
});

describe('loadEdgeForm', () => {
  it('resets to defaults but keeps the output contract when the edge has no data', () => {
    const contract = { crew_id: 'a', task_id: 't', name: 'C', schema_definition: {} };
    const prev = { ...INITIAL_EDGE_FORM, description: 'x', outputContract: contract };
    expect(loadEdgeForm(prev, undefined, undefined)).toEqual({ ...INITIAL_EDGE_FORM, outputContract: contract });
  });

  it('reads saved values with explicit boolean checks', () => {
    const form = loadEdgeForm(INITIAL_EDGE_FORM, {
      logicType: 'ROUTER', routerSchema: 'S', description: 'd', isDefaultRoute: 'yes',
      hitl: { enabled: 1, message: '', timeout_seconds: 0, require_comment: true },
    }, undefined);
    expect(form.logicType).toBe('ROUTER');
    expect(form.routerSchema).toBe('S');
    expect(form.isDefaultRoute).toBe(false);
    expect(form.hitl).toEqual({ ...DEFAULT_HITL, require_comment: true });
  });
});

describe('joinAdjustedLogicType', () => {
  it.each([
    [true, 'NONE', 'AND'],
    [true, 'OR', 'OR'],
    [false, 'AND', 'NONE'],
    [false, 'OR', 'NONE'],
    [false, 'ROUTER', 'ROUTER'],
  ] as const)('isJoin=%s, %s becomes %s', (isJoin, logicType, expected) => {
    expect(joinAdjustedLogicType(isJoin, logicType)).toBe(expected);
  });
});

describe('buildEdgeConfig', () => {
  it('carries router settings only for a router edge', () => {
    const form = { ...INITIAL_EDGE_FORM, logicType: 'ROUTER' as const, routerSchema: 'S', isDefaultRoute: true };
    const config = buildEdgeConfig(form, { checkpoint: true }, null);
    expect(config).toMatchObject({ logicType: 'ROUTER', checkpoint: true, isDefaultRoute: true, routerSchema: 'S', outputContract: null });
    expect(config.routerCondition).toBeUndefined();
    expect(buildEdgeConfig(INITIAL_EDGE_FORM, undefined, null)).not.toHaveProperty('routerSchema');
  });

  it('checkpoints whenever human approval is on', () => {
    const form = { ...INITIAL_EDGE_FORM, hitl: { ...DEFAULT_HITL, enabled: true } };
    expect(buildEdgeConfig(form, undefined, null).checkpoint).toBe(true);
  });
});

describe('routing checks', () => {
  it('spots a condition on a field the schema dropped', () => {
    const groups = [{ subject: 'articles', terms: [{ field: 'score', operator: '==' as never, value: '1' }] }];
    expect(hasRemovedRoutingField(groups, [{ path: 'articles[].score', label: 'score' } as never])).toBe(false);
    expect(hasRemovedRoutingField(groups, [{ path: 'score', label: 'score' } as never])).toBe(true);
  });

  it('blocks saving a conditional route without schema or conditions', () => {
    expect(isSaveBlocked({ ...INITIAL_EDGE_FORM, logicType: 'ROUTER' })).toBe(true);
    expect(isSaveBlocked({ ...INITIAL_EDGE_FORM, logicType: 'ROUTER', isDefaultRoute: true })).toBe(false);
    expect(isSaveBlocked(INITIAL_EDGE_FORM)).toBe(false);
  });
});

describe('approval timeout', () => {
  it.each([[120, '2 minutes'], [7200, '2 hours'], [172800, '2 days']])('formats %s seconds as %s', (seconds, text) => {
    expect(formatTimeout(seconds)).toBe(text);
  });

  it('falls back to a day for an empty value', () => {
    expect(parseTimeout('')).toBe(86400);
    expect(parseTimeout('60')).toBe(60);
  });
});
