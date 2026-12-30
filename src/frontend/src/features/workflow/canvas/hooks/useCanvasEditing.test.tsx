import { act, fireEvent, render } from '@testing-library/react';
import { useState } from 'react';
import { applyEdgeChanges, applyNodeChanges, type Edge, type Node } from 'reactflow';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import useShortcuts from '../../../../hooks/global/useShortcuts';
import { useCanvasHandlers } from '../../../../hooks/workflow/useCanvasHandlers';
import type { CanvasKind } from '../lib/canvasClipboard';
import { useCanvasEditing } from './useCanvasEditing';

const session = vi.hoisted(() => ({ activeCanvasId: 'one', groupId: 'g' }));
vi.mock('../../../../app/sessions/builderCanvasStore', () => {
  const state = () => ({ activeCanvasId: session.activeCanvasId, getActiveCanvas: () => ({ group_id: session.groupId }) });
  return { useBuilderCanvasStore: Object.assign((pick: (s: ReturnType<typeof state>) => unknown) => pick(state()), { getState: state }) };
});
vi.mock('../../../../hooks/global/useExecutionResult', () => ({ useRunResult: () => ({ showRunResult: vi.fn() }) }));
vi.mock('../../../../hooks/global/useExecutionHistory', () => ({ useRunHistory: () => ({ runs: [], fetchRuns: vi.fn() }) }));

const crew = (id: string, selected = false): Node =>
  ({ id, type: 'crewNode', position: { x: 0, y: 0 }, selected, data: { crewId: id, label: id, order: 1 } });

let canvas: { nodes: Node[]; edges: Edge[]; setNodes: (nodes: Node[]) => void; clear: () => void };
const notify = vi.fn();
const fitView = vi.fn();
const clearCanvas = vi.fn();
const openSave = vi.fn();

function Canvas({ start, kind = 'flow' }: { start: { nodes: Node[]; edges: Edge[] }; kind?: CanvasKind }) {
  const [nodes, setNodes] = useState(start.nodes);
  const [edges, setEdges] = useState(start.edges);
  // Not functional updates: the crew canvas applies changes to what it rendered.
  const onNodesChange = (changes: Parameters<typeof applyNodeChanges>[0]) => setNodes(applyNodeChanges(changes, nodes));
  const onEdgesChange = (changes: Parameters<typeof applyEdgeChanges>[0]) => setEdges(applyEdgeChanges(changes, edges));
  const editing = useCanvasEditing({ kind, nodes, edges, onNodesChange, onEdgesChange, notify });
  const { handleClear } = useCanvasHandlers({ nodes, edges, onNodesChange, onEdgesChange });
  useShortcuts({ ...editing, onFitView: fitView, onClearCanvas: clearCanvas, onOpenSaveCrew: openSave, instanceId: 'test' });
  canvas = { nodes, edges, setNodes, clear: handleClear };
  return <input aria-label="name" />;
}

/** False when the page kept the key from the browser, as `dispatchEvent` reports it. */
const press = async (key: string, modifiers: object = {}) => {
  let leftToBrowser = true;
  await act(async () => { leftToBrowser = fireEvent.keyDown(document.activeElement ?? document.body, { key, ...modifiers }); });
  return leftToBrowser;
};
const ctrl = { ctrlKey: true };
const ids = () => canvas.nodes.map(node => node.id);

let time = 0;
/** Later than anything that would join the step before it. */
const later = () => { time += 5_000; };

beforeEach(() => {
  vi.clearAllMocks();
  Object.assign(session, { activeCanvasId: 'one', groupId: 'g' });
  vi.spyOn(performance, 'now').mockImplementation(() => time);
});

describe('canvas keyboard shortcuts', () => {
  it('undoes and redoes with both redo keys', async () => {
    render(<Canvas start={{ nodes: [crew('a'), crew('b')], edges: [] }} />);
    later();
    act(() => canvas.setNodes([crew('a')]));
    later();

    expect(await press('z', ctrl)).toBe(false);
    expect(ids()).toEqual(['a', 'b']);
    later();
    await press('Z', { ...ctrl, shiftKey: true });
    expect(ids()).toEqual(['a']);
    later();
    await press('z', { metaKey: true });
    later();
    await press('y', ctrl);
    expect(ids()).toEqual(['a']);
  });

  it('brings back a cleared canvas with its edges', async () => {
    render(<Canvas start={{ nodes: [crew('a'), crew('b')], edges: [{ id: 'e', source: 'a', target: 'b' }] }} />);
    later();
    // A timer used to apply the edges from before the clear again.
    await act(async () => {
      canvas.clear();
      await new Promise(resolve => { setTimeout(resolve, 10); });
    });
    expect([canvas.nodes, canvas.edges]).toEqual([[], []]);
    later();
    await press('z', ctrl);
    expect([ids(), canvas.edges.map(edge => edge.id)]).toEqual([['a', 'b'], ['e']]);
  });

  it('selects all, copies and pastes', async () => {
    render(<Canvas start={{ nodes: [crew('a'), crew('b')], edges: [{ id: 'e', source: 'a', target: 'b' }] }} />);
    await press('a', ctrl);
    expect(canvas.nodes.every(node => node.selected)).toBe(true);
    await press('c', ctrl);
    await press('v', ctrl);

    expect(canvas.nodes).toHaveLength(4);
    expect(new Set(ids()).size).toBe(4);
    expect(canvas.edges).toHaveLength(2);
    // Only the copies are selected, so they can be moved or deleted at once.
    expect(canvas.nodes.filter(node => node.selected).map(node => node.id)).not.toContain('a');
    expect(notify).toHaveBeenLastCalledWith('Pasted 2 items');
  });

  it('does not paste on the other kind of canvas or in another teamspace', async () => {
    const { unmount } = render(<Canvas start={{ nodes: [crew('a', true)], edges: [] }} />);
    await press('c', ctrl);
    session.groupId = 'other';
    await press('v', ctrl);
    expect(notify).toHaveBeenLastCalledWith(expect.stringContaining('teamspace'));
    unmount();

    render(<Canvas kind="crew" start={{ nodes: [], edges: [] }} />);
    await press('v', ctrl);
    expect(notify).toHaveBeenLastCalledWith('Copied crews can be pasted on a flow');
    expect(canvas.nodes).toEqual([]);
  });

  it('leaves a key to the browser when there is nothing to do', async () => {
    render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    expect(await press('c', ctrl)).toBe(true);
    expect(await press('z', ctrl)).toBe(true);
    expect(await press('p', ctrl)).toBe(true);
  });

  it('clears the canvas with "d d" and never with Ctrl+D', async () => {
    render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    expect(await press('d', ctrl)).toBe(true);
    await press('d', ctrl);
    expect(clearCanvas).not.toHaveBeenCalled();
    await press('d');
    await press('d');
    expect(clearCanvas).toHaveBeenCalledOnce();
  });

  it('does not take a held Shift for the first key of a sequence', async () => {
    render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    await press('Shift', { shiftKey: true });
    await press('d');
    await press('d');
    expect(clearCanvas).toHaveBeenCalledOnce();
  });

  it('opens the save dialog with "s s" and Ctrl+S', async () => {
    render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    expect(await press('s', ctrl)).toBe(false);
    await press('s');
    await press('s');
    expect(openSave).toHaveBeenCalledTimes(2);
  });

  it('leaves the keys of a text field alone', async () => {
    const { getByLabelText } = render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    getByLabelText('name').focus();
    expect(await press('a', ctrl)).toBe(true);
    expect(canvas.nodes[0].selected).toBe(false);
  });

  it('fits the view with "v f", which a single "f" used to swallow', async () => {
    render(<Canvas start={{ nodes: [crew('a')], edges: [] }} />);
    await press('v');
    await press('f');
    expect(fitView).toHaveBeenCalledOnce();
  });
});
