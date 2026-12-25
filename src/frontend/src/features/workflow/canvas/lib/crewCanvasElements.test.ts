import { describe, expect, it } from 'vitest';
import type { Edge, Node } from 'reactflow';
import {
  isReactFlowErrorMessage,
  isSuppressedConsoleError,
  selectCrewCanvasEdges,
  selectCrewCanvasNodes,
} from './crewCanvasElements';

const node = (id: string, type: string, style?: Node['style']): Node => ({
  id, type, position: { x: 0, y: 0 }, data: {}, style,
});

describe('selectCrewCanvasNodes', () => {
  it('keeps agent, task and manager nodes and drops flow nodes', () => {
    const nodes = [node('a', 'agentNode'), node('t', 'taskNode'), node('m', 'managerNode'), node('c', 'crewNode')];
    expect(selectCrewCanvasNodes(nodes).map(n => n.id)).toEqual(['a', 't', 'm']);
  });

  it('strips fixed width and height from agent and task cards only', () => {
    const style = { width: 200, height: 100, color: 'red' };
    const [agent, manager] = selectCrewCanvasNodes([node('a', 'agentNode', style), node('m', 'managerNode', style)]);
    expect(agent.style).toEqual({ color: 'red' });
    expect(manager.style).toBe(style);
  });
});

describe('selectCrewCanvasEdges', () => {
  const nodes = [node('a', 'agentNode'), node('t', 'taskNode')];

  it('keeps the first of duplicate edges between crew nodes and sets a default type', () => {
    const edges: Edge[] = [
      { id: 'e1', source: 'a', target: 't' },
      { id: 'e2', source: 'a', target: 't' },
      { id: 'e3', source: 'a', target: 'missing' },
    ];
    expect(selectCrewCanvasEdges(nodes, edges)).toEqual([{ id: 'e1', source: 'a', target: 't', type: 'default', markerEnd: undefined }]);
  });

  it('normalises the blue marker colour', () => {
    const edges: Edge[] = [{ id: 'e1', source: 'a', target: 't', type: 'animated', markerEnd: { type: 'arrow' as never, color: '#2196f3' } }];
    const [edge] = selectCrewCanvasEdges(nodes, edges);
    expect(edge.type).toBe('animated');
    expect((edge.markerEnd as { color?: string }).color).not.toBe('#2196f3');
  });

  it('returns no edges when the edge list holds a null entry', () => {
    expect(selectCrewCanvasEdges(nodes, [null as unknown as Edge])).toEqual([]);
  });
});

describe('canvas error filters', () => {
  it.each([
    ['ResizeObserver loop completed', true],
    ['undelivered notifications', true],
    ['some other error', false],
  ])('isSuppressedConsoleError(%s) is %s', (msg, expected) => {
    expect(isSuppressedConsoleError(msg)).toBe(expected);
  });

  it('ignores non-string console arguments', () => {
    expect(isSuppressedConsoleError(new Error('ResizeObserver'))).toBe(false);
  });

  it.each([
    ['react-flow broke', true],
    ['ReactFlow broke', true],
    ['Uncaught error while rendering', true],
    ['Uncaught error', false],
    ['', false],
  ])('isReactFlowErrorMessage(%s) is %s', (message, expected) => {
    expect(isReactFlowErrorMessage(message)).toBe(expected);
  });
});
