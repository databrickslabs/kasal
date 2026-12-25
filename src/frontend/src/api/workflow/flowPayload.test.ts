import { describe, expect, it, vi } from 'vitest';
import type { Edge, Node } from 'reactflow';
import type { FlowConfiguration } from '../../types/workflow/flow';
import {
  adoptFlowConfig,
  adoptFlowConfigOnNodes,
  emptyFlowConfig,
  formatFlowId,
  hasResponse,
  normaliseFlowConfig,
  normaliseFlowEdges,
  normaliseFlowNodes,
  responseDetail,
} from './flowPayload';

describe('formatFlowId', () => {
  it('puts the dashes back into a 32-character id and leaves anything else alone', () => {
    expect(formatFlowId('0123456789abcdef0123456789abcdef')).toBe('01234567-89ab-cdef-0123-456789abcdef');
    expect(formatFlowId('01234567-89ab-cdef-0123-456789abcdef')).toBe('01234567-89ab-cdef-0123-456789abcdef');
    expect(formatFlowId('short')).toBe('short');
    expect(formatFlowId('')).toBe('');
  });
});

describe('adoptFlowConfig', () => {
  it('copies flow_config to flowConfig, and onto every node with data', () => {
    const flow = { flow_config: { id: 'c' }, nodes: [{ id: 'a', data: { x: 1 } }, { id: 'b' }] as Node[], flowConfig: undefined as unknown };
    adoptFlowConfigOnNodes(flow);
    expect(flow.flowConfig).toEqual({ id: 'c' });
    expect(flow.nodes).toEqual([{ id: 'a', data: { x: 1, flowConfig: { id: 'c' } } }, { id: 'b' }]);
    const bare = { nodes: [{ id: 'a', data: {} }] };
    expect(adoptFlowConfigOnNodes(bare)).toEqual({ nodes: [{ id: 'a', data: {} }] });
    expect(adoptFlowConfig({ id: 'x' })).toEqual({ id: 'x' });
  });
});

describe('normaliseFlowConfig', () => {
  const config = {
    id: '', name: '', routers: [{ name: 'r' }],
    listeners: [
      { id: 'l1', name: 'L1', crewId: 'c', crewName: 'C', conditionType: 'ROUTER', tasks: [{ id: 't', name: 'T', agent_id: 'a' }],
        routerConfig: { defaultRoute: 'r1', routes: [{ name: 'r1', condition: 'x', taskIds: ['t'] }] } },
      { id: 'l2', name: 'L2', crewId: 'c', crewName: 'C', conditionType: 'ROUTER' },
    ],
    actions: [{ id: 'a1', crewId: 'c', crewName: 'C', taskId: 't', taskName: 'T' }],
    startingPoints: [
      { crewId: 'c', crewName: 'C', taskId: 't', taskName: 'T', isStartPoint: true },
      { crewId: 'c', crewName: 'C', taskId: 'u', taskName: 'U', isStartPoint: false },
    ],
  } as unknown as FlowConfiguration;

  it('keeps unknown keys, fills the defaults, and traces each item', () => {
    vi.spyOn(Date, 'now').mockReturnValue(1000);
    const trace = vi.fn();
    const out = normaliseFlowConfig(config, 'Flow', trace);
    expect(out).toMatchObject({ id: 'flow-1000', name: 'Flow', type: 'default', routers: [{ name: 'r' }] });
    expect(out.listeners[0]).toEqual({
      id: 'l1', name: 'L1', crewId: 'c', crewName: 'C', listenToTaskIds: [], listenToTaskNames: [],
      tasks: [{ id: 't', name: 'T', agent_id: 'a', description: '', expected_output: '', tools: [], context: [], markdown: false }],
      state: { stateType: 'unstructured', stateDefinition: '', stateData: {} }, conditionType: 'ROUTER',
      routerConfig: { defaultRoute: 'r1', routes: [{ name: 'r1', condition: 'x', taskIds: ['t'] }] },
    });
    expect(out.listeners[1]).not.toHaveProperty('routerConfig');
    expect(out.listeners[0].state).not.toBe(out.listeners[1].state);
    expect(out.startingPoints).toEqual([{ crewId: 'c', crewName: 'C', taskId: 't', taskName: 'T', isStartPoint: true }]);
    expect(trace.mock.calls.map(call => call[0])).toEqual([
      'Processing listener:', 'Processing listener:', 'Processing action:', 'Processing starting point:',
    ]);
    expect(emptyFlowConfig('Flow')).toEqual({ id: 'flow-1000', name: 'Flow', type: 'default', listeners: [], actions: [], startingPoints: [] });
    vi.restoreAllMocks();
  });
});

describe('nodes and edges', () => {
  it('keeps the visual properties that are set and nothing that is not', () => {
    const nodes = [
      { id: 'n1', type: 'crewNode', position: { x: 1, y: 2 }, width: 0, style: { a: 1 }, dragging: false, data: { label: 'One' } },
      { id: 'n2', type: 'crewNode' },
    ] as unknown as Node[];
    expect(normaliseFlowNodes(nodes)).toEqual([
      { id: 'n1', type: 'crewNode', position: { x: 1, y: 2 }, width: 0, style: { a: 1 }, dragging: false, data: { label: 'One' } },
      { id: 'n2', type: 'crewNode', position: { x: 0, y: 0 }, data: { label: 'n2' } },
    ]);
    const edges = [{ id: 'e', source: 'a', target: 'b', label: '', animated: false, data: { configured: true } }] as unknown as Edge[];
    expect(normaliseFlowEdges(edges)).toEqual([
      { id: 'e', source: 'a', target: 'b', type: 'default', animated: false, data: { configured: true }, sourceHandle: undefined, targetHandle: undefined },
    ]);
  });
});

describe('error helpers', () => {
  it('reads the response and its detail when they are there', () => {
    expect(hasResponse({ response: undefined })).toBe(true);
    expect(hasResponse(new Error('x'))).toBe(false);
    expect(hasResponse(null)).toBe(false);
    expect(responseDetail({ response: { data: { detail: 'in use' } } })).toBe('in use');
    expect(responseDetail({ response: { data: 'text' } })).toBeUndefined();
    expect(responseDetail('nope')).toBeUndefined();
  });
});
