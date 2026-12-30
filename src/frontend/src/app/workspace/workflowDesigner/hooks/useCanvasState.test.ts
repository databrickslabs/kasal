import { act, renderHook } from '@testing-library/react';
import type { Node } from 'reactflow';
import { beforeEach, describe, expect, it } from 'vitest';
import { useBuilderCanvasStore } from '../../../sessions/builderCanvasStore';
import { useActiveCanvas, useFlowCanvasState } from './useCanvasState';

const crew = (id: string, selected = false): Node =>
  ({ id, type: 'crewNode', position: { x: 0, y: 0 }, selected, data: { label: id } });
const hook = () => renderHook(() => useFlowCanvasState(useActiveCanvas())).result;
const selected = (nodes: Node[]) => nodes.filter(node => node.selected).map(node => node.id);

describe('useFlowCanvasState', () => {
  beforeEach(() => {
    useBuilderCanvasStore.setState({ canvases: [], activeCanvasId: null });
    const { createCanvas, updateCanvasFlowNodes } = useBuilderCanvasStore.getState();
    updateCanvasFlowNodes(createCanvas('Session', 'flow'), [crew('a'), crew('b')]);
  });

  it('selects crews without changing what the session saves', () => {
    const result = hook();
    const saved = useBuilderCanvasStore.getState().canvases;
    act(() => result.current.onFlowNodesChange([{ type: 'select', id: 'b', selected: true }]));
    expect(selected(result.current.flowNodes)).toEqual(['b']);
    expect(useBuilderCanvasStore.getState().canvases).toBe(saved);

    act(() => result.current.onFlowNodesChange([{ type: 'select', id: 'b', selected: false }]));
    expect(selected(result.current.flowNodes)).toEqual([]);
  });

  it('keeps the selection while a crew moves, and drops a removed crew from it', () => {
    const result = hook();
    act(() => result.current.onFlowNodesChange(['a', 'b'].map(id => ({ type: 'select' as const, id, selected: true }))));
    act(() => result.current.onFlowNodesChange([{ type: 'position', id: 'a', position: { x: 50, y: 0 } }]));
    expect(selected(result.current.flowNodes)).toEqual(['a', 'b']);
    act(() => result.current.onFlowNodesChange([{ type: 'remove', id: 'a' }]));
    act(() => result.current.onFlowNodesChange([{ type: 'add', item: crew('a') }]));
    expect(selected(result.current.flowNodes)).toEqual(['b']);
  });

  it('selects a crew that is added selected', () => {
    const result = hook();
    act(() => result.current.onFlowNodesChange([{ type: 'add', item: crew('c', true) }]));
    expect(selected(result.current.flowNodes)).toEqual(['c']);
  });
});
