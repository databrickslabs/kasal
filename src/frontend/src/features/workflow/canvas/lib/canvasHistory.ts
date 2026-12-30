import type { Edge, EdgeChange, Node, NodeChange } from 'reactflow';

export interface CanvasContent {
  nodes: Node[];
  edges: Edge[];
}

/** How many steps can be undone. */
const MAX_STEPS = 50;
/** A delete removes nodes, then their edges: changes this close are one step. */
const SAME_STEP_MS = 100;
/** A drag, or the automatic layout that follows an edit, joins the step before it. */
const SAME_MOVE_MS = 500;
/** What is opened can still arrive, and be laid out, this long after. */
const OPENING_MS = 1000;

const structureOf = ({ nodes, edges }: CanvasContent): string => JSON.stringify([
  nodes.map(node => node.id).sort(),
  edges.map(edge => `${edge.id} ${edge.source} ${edge.target}`).sort(),
]);

const hasMoved = (before: Node[], after: Node[]): boolean => {
  const positions = new Map(before.map(node => [node.id, node.position]));
  return after.some(({ id, position }) => {
    const was = positions.get(id);
    return was !== undefined && (Math.abs(was.x - position.x) > 0.5 || Math.abs(was.y - position.y) > 0.5);
  });
};

/** Nothing of `before` is left: another crew was opened, which is not an edit. */
const isReplaced = (before: CanvasContent, after: CanvasContent): boolean => {
  const kept = new Set(after.nodes.map(node => node.id));
  return before.nodes.length > 0 && after.nodes.length > 0 && !before.nodes.some(node => kept.has(node.id));
};

/** A whole crew appears on an empty canvas: it was opened. By hand, nodes come one by one. */
const isOpened = (before: CanvasContent, after: CanvasContent): boolean =>
  before.nodes.length === 0 && after.nodes.length > 1;

/**
 * The undo steps of one canvas.
 *
 * It is shown every state of the canvas and keeps those where a node or an edge
 * was added or removed, or a node moved. That covers every way to edit (keyboard,
 * node buttons, dialogs, generation) without each one having to record itself.
 * A change to a node's content only, such as its status during a run, is no step.
 */
export class CanvasHistory {
  private canvasId: string | null = null;
  private present: CanvasContent = { nodes: [], edges: [] };
  private past: CanvasContent[] = [];
  private future: CanvasContent[] = [];
  private changedAt = -Infinity;
  /** Changes before these times come from opening or restoring, not from an edit. */
  private structureCountsFrom = 0;
  private movesCountFrom = 0;
  private pasting = false;

  /** The next change is a paste, a step even when it fills an empty canvas. */
  expectPaste(): void {
    this.pasting = true;
  }

  show(canvasId: string | null, next: CanvasContent, now: number): void {
    if (canvasId !== this.canvasId) {
      this.canvasId = canvasId;
      this.restart(next, now);
      return;
    }
    const before = this.present;
    this.present = next;
    const restructured = structureOf(before) !== structureOf(next);
    if (!restructured && !hasMoved(before.nodes, next.nodes)) return;
    if (isReplaced(before, next)) {
      this.restart(next, now);
      return;
    }
    if (now < (restructured ? this.structureCountsFrom : this.movesCountFrom)) return;
    if (isOpened(before, next) && !this.pasting) {
      this.restart(next, now);
      return;
    }
    this.pasting = false;
    const sameStep = now - this.changedAt < (restructured ? SAME_STEP_MS : SAME_MOVE_MS);
    this.changedAt = now;
    this.future = [];
    if (!sameStep) this.past = [...this.past, before].slice(-MAX_STEPS);
  }

  /** The state to go back to, or null when there is none. */
  undo(now: number): CanvasContent | null {
    return this.step(this.past, this.future, now);
  }

  redo(now: number): CanvasContent | null {
    return this.step(this.future, this.past, now);
  }

  private step(from: CanvasContent[], to: CanvasContent[], now: number): CanvasContent | null {
    const target = from.pop();
    if (!target) return null;
    to.push(this.present);
    this.changedAt = -Infinity;
    this.structureCountsFrom = now + SAME_STEP_MS;
    this.movesCountFrom = now + SAME_MOVE_MS;
    return target;
  }

  /** `content` was opened: it, and how it is laid out at first, is no edit. */
  private restart(content: CanvasContent, now: number): void {
    this.present = content;
    this.structureCountsFrom = this.movesCountFrom = now + OPENING_MS;
    this.past = [];
    this.future = [];
    this.changedAt = -Infinity;
    this.pasting = false;
  }
}

/** Replaces everything; React Flow reads an empty list as "no change". */
const replaceAll = <T extends Node | Edge>(current: T[], next: T[]) => (
  next.length > 0
    ? next.map(item => ({ type: 'reset' as const, item }))
    : current.map(({ id }) => ({ type: 'remove' as const, id }))
);

/**
 * The React Flow changes that bring the canvas to `target`. What is still on the
 * canvas keeps its content: undoing a move does not revert an edited agent.
 */
export function changesTo(current: CanvasContent, target: CanvasContent): { nodes: NodeChange[]; edges: EdgeChange[] } {
  const nodesNow = new Map(current.nodes.map(node => [node.id, node]));
  const edgesNow = new Map(current.edges.map(edge => [edge.id, edge]));
  const nodes = target.nodes.map(node => {
    const now = nodesNow.get(node.id);
    return now ? { ...now, position: node.position, positionAbsolute: undefined } : node;
  });
  const edges = target.edges.map(edge => {
    const now = edgesNow.get(edge.id);
    return now && now.source === edge.source && now.target === edge.target ? now : edge;
  });
  return { nodes: replaceAll(current.nodes, nodes), edges: replaceAll(current.edges, edges) };
}
