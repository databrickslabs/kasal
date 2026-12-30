import { applyEdgeChanges, applyNodeChanges, type Edge, type Node } from 'reactflow';
import { describe, expect, it } from 'vitest';
import { CanvasHistory, changesTo, type CanvasContent } from './canvasHistory';

const node = (id: string, x = 0, data: object = {}): Node => ({ id, type: 'agentNode', position: { x, y: 0 }, data });
const edge = (source: string, target: string): Edge => ({ id: `${source}-${target}`, source, target });

/** A canvas whose history sees each state it is given; `at` is in milliseconds. */
function canvas(start: CanvasContent) {
  const history = new CanvasHistory();
  let now = 0;
  let content = start;
  history.show('session', content, now);
  now = 5_000; // Opened long ago.
  const show = (next: Partial<CanvasContent>, after = 5_000) => {
    now += after;
    content = { ...content, ...next };
    history.show('session', content, now);
  };
  const go = (direction: 'undo' | 'redo') => {
    now += 5_000;
    const target = history[direction](now);
    if (!target) return null;
    const changes = changesTo(content, target);
    show({ nodes: applyNodeChanges(changes.nodes, content.nodes), edges: applyEdgeChanges(changes.edges, content.edges) }, 1);
    return content;
  };
  return { history, show, undo: () => go('undo'), redo: () => go('redo'), get content() { return content; } };
}

const ids = (content: CanvasContent | null) => content && [content.nodes.map(n => n.id), content.edges.map(e => e.id)];

describe('CanvasHistory', () => {
  it('undoes and redoes a delete with its edges as one step', () => {
    const board = canvas({ nodes: [node('a'), node('b')], edges: [edge('a', 'b')] });
    board.show({ nodes: [node('a')] });
    board.show({ edges: [] }, 5);

    expect(ids(board.undo())).toEqual([['a', 'b'], ['a-b']]);
    expect(ids(board.redo())).toEqual([['a'], []]);
    expect(board.redo()).toBeNull();
  });

  it('undoes the first node back to an empty canvas', () => {
    const board = canvas({ nodes: [], edges: [] });
    board.show({ nodes: [node('a')] });
    expect(ids(board.undo())).toEqual([[], []]);
    expect(ids(board.redo())).toEqual([['a'], []]);
  });

  it('takes a whole drag back in one step', () => {
    const board = canvas({ nodes: [node('a', 0)], edges: [] });
    for (const x of [10, 20, 30, 40]) board.show({ nodes: [node('a', x)] }, x === 10 ? 5_000 : 16);
    expect(board.undo()?.nodes[0].position.x).toBe(0);
    expect(board.redo()?.nodes[0].position.x).toBe(40);
  });

  it('counts the layout that follows an edit as part of it', () => {
    const board = canvas({ nodes: [node('a', 0)], edges: [] });
    board.show({ nodes: [node('a', 0), node('b', 0)] });
    board.show({ nodes: [node('a', 0), node('b', 300)] }, 200);
    expect(ids(board.undo())).toEqual([['a'], []]);
    expect(board.undo()).toBeNull();
  });

  it('keeps an edited agent when a move is undone', () => {
    const board = canvas({ nodes: [node('a', 0, { role: 'old' })], edges: [] });
    board.show({ nodes: [node('a', 50, { role: 'old' })] });
    board.show({ nodes: [node('a', 50, { role: 'new' })] });
    const undone = board.undo();
    expect(undone?.nodes[0]).toMatchObject({ position: { x: 0 }, data: { role: 'new' } });
  });

  it('does not count a run that only changes the status of nodes', () => {
    const board = canvas({ nodes: [node('a')], edges: [] });
    board.show({ nodes: [node('a', 0, { status: 'running' })] });
    expect(board.undo()).toBeNull();
  });

  it('forgets what was undone once the canvas is edited again', () => {
    const board = canvas({ nodes: [node('a')], edges: [] });
    board.show({ nodes: [node('a'), node('b')] });
    board.undo();
    board.show({ nodes: [node('a'), node('c')] });
    expect(board.redo()).toBeNull();
    expect(ids(board.undo())).toEqual([['a'], []]);
  });

  it('never brings one session into another', () => {
    const { history } = canvas({ nodes: [node('a')], edges: [] });
    history.show('session', { nodes: [node('a'), node('b')], edges: [] }, 20_000);
    // The crew canvas shows the old nodes under the new id first, then swaps them.
    history.show('other', { nodes: [node('a'), node('b')], edges: [] }, 30_000);
    history.show('other', { nodes: [], edges: [] }, 30_005);
    history.show('other', { nodes: [node('x')], edges: [] }, 30_100);
    expect(history.undo(40_000)).toBeNull();
  });

  it('does not empty the canvas right after a crew was opened on it', () => {
    const board = canvas({ nodes: [], edges: [] });
    board.show({ nodes: [node('a'), node('b')] });
    board.show({ nodes: [node('a'), node('b', 300)] }, 600);
    expect(board.undo()).toBeNull();
  });

  it('undoes a paste on an empty canvas', () => {
    const board = canvas({ nodes: [], edges: [] });
    board.history.expectPaste();
    board.show({ nodes: [node('a'), node('b')] });
    expect(ids(board.undo())).toEqual([[], []]);
  });

  it('brings a cleared canvas back, and clears it again', () => {
    const board = canvas({ nodes: [node('a'), node('b')], edges: [] });
    board.show({ nodes: [] });
    expect(ids(board.undo())).toEqual([['a', 'b'], []]);
    expect(ids(board.redo())).toEqual([[], []]);
    expect(ids(board.undo())).toEqual([['a', 'b'], []]);
  });

  it('starts again when another crew replaces the canvas', () => {
    const board = canvas({ nodes: [node('a')], edges: [] });
    board.show({ nodes: [node('a'), node('b')] });
    board.show({ nodes: [node('x'), node('y')] });
    expect(board.undo()).toBeNull();
  });
});
