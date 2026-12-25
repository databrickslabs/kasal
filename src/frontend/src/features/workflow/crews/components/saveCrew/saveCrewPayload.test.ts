import { AxiosError } from 'axios';
import type { Edge, Node } from 'reactflow';
import { describe, expect, it } from 'vitest';
import {
  collectEntityIds,
  crewUpdatePayload,
  dedupeEdges,
  dedupeNodes,
  edgesBetween,
  executionConfigFrom,
  newCrewPayload,
  saveErrorMessage,
  type CrewExecutionSettings,
} from './saveCrewPayload';

const position = { x: 0, y: 0 };
const node = (id: string, type: string, data: Record<string, unknown> = {}): Node => ({ id, type, position, data });
const edge = (id: string, source: string, target: string): Edge => ({ id, source, target });

const settings: CrewExecutionSettings = {
  processType: 'sequential',
  reasoningEnabled: false,
  reasoningLLM: 'reasoner',
  reasoningConfig: { effort: 'low' } as never,
  managerLLM: 'manager',
};

describe('dedupeNodes / dedupeEdges / edgesBetween', () => {
  it('keeps the first node of each id, in order', () => {
    const nodes = [node('a', 'agentNode', { n: 1 }), node('b', 'taskNode'), node('a', 'agentNode', { n: 2 })];
    expect(dedupeNodes(nodes).map(n => [n.id, n.data.n])).toEqual([['a', 1], ['b', undefined]]);
  });

  it('keeps the first edge of each source → target pair, whatever its id', () => {
    const edges = [edge('1', 'a', 'b'), edge('2', 'a', 'b'), edge('3', 'b', 'a')];
    expect(dedupeEdges(edges).map(e => e.id)).toEqual(['1', '3']);
  });

  it('drops edges with an end that is not on the canvas', () => {
    const edges = [edge('1', 'a', 'b'), edge('2', 'a', 'gone'), edge('3', 'gone', 'b')];
    expect(edgesBetween(edges, [node('a', 'agentNode'), node('b', 'taskNode')]).map(e => e.id)).toEqual(['1']);
  });
});

describe('collectEntityIds', () => {
  it('reads numeric ids from data first, then from the node id, once each', () => {
    const nodes = [
      node('agent-12-uuid', 'agentNode', { agentId: '007' }),
      node('agent-34', 'agentNode', { agentId: 'not-a-number' }),
      node('agent-x', 'agentNode'),
      node('agent-7', 'agentNode', { agentId: 7 }),
      node('task-9', 'taskNode', { agentId: 99 }),
    ];
    expect(collectEntityIds(nodes, 'agent')).toEqual(['7', '34']);
  });

  it('reads task ids the same way', () => {
    const nodes = [node('task-9', 'taskNode', { taskId: '9' }), node('task-10', 'taskNode'), node('task-zz', 'taskNode')];
    expect(collectEntityIds(nodes, 'task')).toEqual(['9', '10']);
  });
});

describe('executionConfigFrom', () => {
  it('sends the reasoning and manager models only where they apply', () => {
    expect(executionConfigFrom(settings)).toEqual({
      process: 'sequential', reasoning: false, reasoning_llm: undefined,
      reasoning_config: { effort: 'low' }, manager_llm: undefined,
    });
    expect(executionConfigFrom({ ...settings, processType: 'hierarchical', reasoningEnabled: true })).toEqual(
      expect.objectContaining({ process: 'hierarchical', reasoning: true, reasoning_llm: 'reasoner', manager_llm: 'manager' }),
    );
  });

  it('leaves an empty model out even when it would apply', () => {
    const config = executionConfigFrom({ ...settings, processType: 'hierarchical', reasoningEnabled: true, reasoningLLM: '', managerLLM: '' });
    expect(config.reasoning_llm).toBeUndefined();
    expect(config.manager_llm).toBeUndefined();
  });
});

describe('newCrewPayload / crewUpdatePayload', () => {
  const nodes = [
    node('agent-1', 'agentNode', { agentId: 1 }),
    node('agent-1', 'agentNode'),
    node('task-2', 'taskNode', { taskId: 2, config: { llm_guardrail: undefined } }),
  ];
  const edges = [edge('e', 'agent-1', 'task-2'), edge('e2', 'agent-1', 'task-2'), edge('x', 'agent-1', 'gone')];

  it('builds a new crew from the cleaned-up canvas', () => {
    const payload = newCrewPayload('Crew', nodes, edges, settings);
    expect(payload).toEqual(expect.objectContaining({ name: 'Crew', agent_ids: ['1'], task_ids: ['2'], process: 'sequential' }));
    expect(payload.nodes.map(n => n.id)).toEqual(['agent-1', 'task-2']);
    expect(payload.nodes[1].data.config).toEqual({ llm_guardrail: null, markdown: false });
    expect(payload.edges.map(e => e.id)).toEqual(['e']);
  });

  it('leaves the ids of an update to the service and sends the canvas as given', () => {
    const payload = crewUpdatePayload('Crew', nodes, edges, settings);
    expect(payload).toEqual(expect.objectContaining({ name: 'Crew', agent_ids: [], task_ids: [], nodes, edges }));
  });
});

describe('saveErrorMessage', () => {
  const axiosError = (data: unknown) => {
    const err = new AxiosError('Request failed');
    err.response = { status: 422, data } as AxiosError['response'];
    return err;
  };

  it.each([
    ['a string body', 'plain body', 'plain body'],
    ['a validation detail list', { detail: [{ msg: 'field required' }] }, 'field required'],
    ['a detail list of strings', { detail: ['first'] }, 'first'],
    ['an empty detail list', { detail: [] }, 'Validation error'],
    ['a detail string', { detail: 'nope' }, 'nope'],
    ['a message', { message: 'server says no' }, 'server says no'],
    ['a body without either', { other: 1 }, 'Failed to save crew'],
  ])('reads %s', (_label, data, expected) => {
    expect(saveErrorMessage(axiosError(data))).toBe(expected);
  });

  it('falls back to the error message, then to a generic one', () => {
    expect(saveErrorMessage(axiosError(''))).toBe('Request failed');
    expect(saveErrorMessage(new Error('plain'))).toBe('plain');
    expect(saveErrorMessage('weird')).toBe('Failed to save crew');
  });
});
