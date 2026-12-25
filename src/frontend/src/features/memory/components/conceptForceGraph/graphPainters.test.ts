import { describe, expect, it, vi } from 'vitest';
import { drawLink, drawNode } from './graphPainters';
import type { PaintState, PhysicsNode } from './graphTypes';

type Recorded = CanvasRenderingContext2D & { calls: Array<[string, unknown[]]>; writes: Array<[string, unknown]> };

/** A canvas context that records method calls and property writes in order. */
function recordingCtx(): Recorded {
  const calls: Array<[string, unknown[]]> = [];
  const writes: Array<[string, unknown]> = [];
  const target: Record<string, unknown> = { calls, writes, measureText: () => ({ width: 20 }) };
  return new Proxy(target, {
    get: (t, key: string) => {
      if (key in t) return t[key];
      return (...args: unknown[]) => { calls.push([key, args]); };
    },
    set: (t, key: string, value) => { writes.push([key, value]); t[key] = value; return true; },
  }) as unknown as Recorded;
}

const node = (id: string, over: Partial<PhysicsNode> = {}): PhysicsNode => ({
  id, label: id, count: 1, avgImportance: 0.5, lines: [id], radius: 20, x: 10, y: 10, ...over,
});

const paint = (over: Partial<PaintState> = {}): PaintState => ({
  colors: { fills: ['#111111'], text: '#222222', edge: '#333333', focus: '#444444', shadow: '#555555', paper: '#666666' },
  activeIds: new Set(),
  hoveredId: null,
  neighbours: new Map([['a', new Set(['b'])], ['b', new Set(['a'])]]),
  maxEdgeWeight: 4,
  importanceColor: vi.fn(() => '#777777'),
  ...over,
});

const written = (ctx: Recorded, key: string) => ctx.writes.filter(([k]) => k === key).map(([, v]) => v);

describe('drawNode', () => {
  it('dims a node that is neither hovered nor a neighbour of the hovered node', () => {
    const ctx = recordingCtx();
    drawNode(node('c'), ctx, 1, paint({ hoveredId: 'a' }));
    expect(written(ctx, 'globalAlpha')).toEqual([0.18, 0.18]);
  });

  it('keeps the hovered node and its neighbours at full strength, focused one with a thick border', () => {
    const focused = recordingCtx();
    drawNode(node('a'), focused, 1, paint({ hoveredId: 'a' }));
    expect(written(focused, 'lineWidth')).toEqual([2.5]);
    expect(written(focused, 'shadowBlur')).toEqual([10, 0]);

    const neighbour = recordingCtx();
    drawNode(node('b'), neighbour, 1, paint({ hoveredId: 'a' }));
    expect(written(neighbour, 'globalAlpha')).toEqual([1, 1]);
    expect(written(neighbour, 'lineWidth')).toEqual([1.2]);
  });

  it('draws the dashed importance ring and a bold label for a pinned node', () => {
    const ctx = recordingCtx();
    const state = paint({ activeIds: new Set(['a']) });
    drawNode(node('a', { avgImportance: 0.9 }), ctx, 1, state);
    expect(state.importanceColor).toHaveBeenCalledWith(0.9);
    expect(ctx.calls.filter(([m]) => m === 'setLineDash').map(([, a]) => a[0])).toEqual([[4, 3], []]);
    expect(written(ctx, 'lineWidth')).toEqual([2, 2]);
    expect(String(written(ctx, 'font')[0])).toMatch(/^700 /);
  });

  it('skips the label when the node is too small at the current zoom, and unplaced nodes entirely', () => {
    const small = recordingCtx();
    drawNode(node('a'), small, 0.2, paint());
    expect(small.calls.some(([m]) => m === 'fillText')).toBe(false);

    const unplaced = recordingCtx();
    drawNode(node('a', { x: undefined }), unplaced, 1, paint());
    expect(unplaced.calls).toEqual([]);
  });
});

describe('drawLink', () => {
  const link = (label?: string) => ({ source: node('a'), target: node('b', { x: 30 }), weight: 2, label });

  it('writes the relation label at the midpoint unless the link is dimmed', () => {
    const ctx = recordingCtx();
    drawLink(link('knows'), ctx, 1, paint());
    expect(ctx.calls.find(([m]) => m === 'fillText')?.[1]).toEqual(['knows', 20, 10]);
    expect(written(ctx, 'lineWidth')).toEqual([0.5 + 0.5 * 1.6]);

    const dimmed = recordingCtx();
    drawLink(link('knows'), dimmed, 1, paint({ hoveredId: 'z' }));
    expect(dimmed.calls.some(([m]) => m === 'fillText')).toBe(false);
  });

  it('ignores links whose endpoints are not resolved to placed nodes yet', () => {
    const ctx = recordingCtx();
    drawLink({ source: 'a', target: 'b', weight: 1 }, ctx, 1, paint());
    expect(ctx.calls).toEqual([]);
  });
});
