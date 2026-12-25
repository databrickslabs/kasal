/**
 * Canvas painters force-graph calls on every frame. They are pure functions of
 * the node/link, the zoom scale and the current PaintState (read from a ref by
 * the caller), so the graph's callbacks never need rebinding to see new state.
 */
import { alpha } from '@mui/material/styles';
import { hashId, LABEL_LINE_H } from './graphModel';
import type { GraphColors, PaintState, PhysicsLink, PhysicsNode } from './graphTypes';

const DIMMED_ALPHA = 0.18;

interface NodeEmphasis {
  isFocused: boolean;
  isPinned: boolean;
  dimmed: boolean;
}

function linkStrokeStyle(isFocused: boolean, dimmed: boolean, colors: GraphColors): string {
  if (isFocused) return alpha(colors.focus, 0.7);
  return dimmed ? alpha(colors.edge, 0.05) : alpha(colors.edge, 0.22);
}

/**
 * Relation name at the midpoint, on a backing so the line does not strike
 * through it.
 */
function drawLinkLabel(
  ctx: CanvasRenderingContext2D,
  label: string,
  midpoint: { x: number; y: number },
  scale: number,
  colors: GraphColors,
): void {
  const size = 10 / Math.max(scale, 1);
  ctx.font = `${size}px Inter, system-ui, sans-serif`;
  const { x: mx, y: my } = midpoint;
  const w  = ctx.measureText(label).width + size * 0.8;
  ctx.fillStyle = colors.paper;
  ctx.fillRect(mx - w / 2, my - size * 0.75, w, size * 1.5);
  ctx.fillStyle    = colors.edge;
  ctx.textAlign    = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillText(label, mx, my);
}

export function drawLink(
  link: PhysicsLink,
  ctx: CanvasRenderingContext2D,
  scale: number,
  paint: PaintState,
): void {
  const a = link.source;
  const b = link.target;
  if (typeof a !== 'object' || typeof b !== 'object') return;
  if (a.x == null || a.y == null || b.x == null || b.y == null) return;

  const focus     = paint.hoveredId;
  const isFocused = focus != null && (a.id === focus || b.id === focus);
  const dimmed    = focus != null && !isFocused;
  const wRatio    = link.weight / paint.maxEdgeWeight;

  ctx.beginPath();
  ctx.moveTo(a.x, a.y);
  ctx.lineTo(b.x, b.y);
  ctx.strokeStyle = linkStrokeStyle(isFocused, dimmed, paint.colors);
  ctx.lineWidth   = 0.5 + wRatio * 1.6;
  ctx.lineCap     = 'round';
  ctx.stroke();

  // Skipped when zoomed far out, where it is noise.
  if (link.label && scale > 0.45 && !dimmed) {
    drawLinkLabel(ctx, link.label, { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 }, scale, paint.colors);
  }
}

/** Hover focus, its neighbours, and the pinned (active filter) concepts. */
function nodeEmphasis(node: PhysicsNode, paint: PaintState): NodeEmphasis {
  const focus       = paint.hoveredId;
  const isFocused   = node.id === focus;
  const focusNbrs   = focus ? paint.neighbours.get(focus) : null;
  const highlighted = !focus || isFocused || (focusNbrs?.has(node.id) ?? false);
  return { isFocused, isPinned: paint.activeIds.has(node.id), dimmed: !!focus && !highlighted };
}

/** Drop shadow + focus glow. */
function applyNodeShadow(ctx: CanvasRenderingContext2D, isFocused: boolean, colors: GraphColors): void {
  if (isFocused) {
    ctx.shadowColor = alpha(colors.focus, 0.2);
    ctx.shadowBlur  = 10;
  } else {
    ctx.shadowColor = colors.shadow;
    ctx.shadowBlur  = 4;
    ctx.shadowOffsetY = 1.5;
  }
}

function borderStyle(emphasis: NodeEmphasis, colors: GraphColors): { width: number; color: string } {
  if (emphasis.isFocused) return { width: 2.5, color: colors.focus };
  if (emphasis.isPinned) return { width: 2, color: colors.focus };
  return { width: 1.2, color: alpha(colors.edge, 0.15) };
}

/**
 * Pinned-selection dashed ring — coloured by importance so the rim doubles as
 * the importance channel for pinned concepts.
 */
function drawPinnedRing(
  ctx: CanvasRenderingContext2D,
  node: PhysicsNode,
  centre: { x: number; y: number },
  dimmed: boolean,
  importanceColor: (value: number) => string,
): void {
  ctx.beginPath();
  ctx.arc(centre.x, centre.y, node.radius + 6, 0, Math.PI * 2);
  ctx.setLineDash([4, 3]);
  ctx.strokeStyle = importanceColor(node.avgImportance);
  ctx.lineWidth   = 2;
  ctx.globalAlpha = dimmed ? DIMMED_ALPHA : 0.85;
  ctx.stroke();
  ctx.setLineDash([]);
  ctx.globalAlpha = dimmed ? DIMMED_ALPHA : 1;
}

function drawNodeLabel(
  ctx: CanvasRenderingContext2D,
  node: PhysicsNode,
  centre: { x: number; y: number },
  bold: boolean,
  textColor: string,
): void {
  const fontSize = Math.max(9, Math.min(13, node.radius * 0.52));
  ctx.font         = `${bold ? 700 : 500} ${fontSize}px system-ui, -apple-system, sans-serif`;
  ctx.textAlign    = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillStyle    = textColor;

  const lines  = node.lines;
  const startY = centre.y - ((lines.length - 1) / 2) * LABEL_LINE_H;
  for (let i = 0; i < lines.length; i++) {
    const y = startY + i * LABEL_LINE_H;
    ctx.fillText(lines[i], centre.x, y);
  }
}

export function drawNode(
  node: PhysicsNode,
  ctx: CanvasRenderingContext2D,
  scale: number,
  paint: PaintState,
): void {
  if (node.x == null || node.y == null) return;
  const centre   = { x: node.x, y: node.y };
  const emphasis = nodeEmphasis(node, paint);
  const { colors } = paint;
  const baseAlpha = emphasis.dimmed ? DIMMED_ALPHA : 1;

  ctx.save();
  ctx.globalAlpha = baseAlpha;
  applyNodeShadow(ctx, emphasis.isFocused, colors);

  // Main fill.
  ctx.beginPath();
  ctx.arc(centre.x, centre.y, node.radius, 0, Math.PI * 2);
  ctx.fillStyle = colors.fills[hashId(node.id) % colors.fills.length];
  ctx.fill();
  ctx.globalAlpha = baseAlpha;
  ctx.shadowBlur  = 0;
  ctx.shadowOffsetY = 0;

  // Border (strokes the same arc path as the fill).
  const border = borderStyle(emphasis, colors);
  ctx.lineWidth   = border.width;
  ctx.strokeStyle = border.color;
  ctx.stroke();

  if (emphasis.isPinned) drawPinnedRing(ctx, node, centre, emphasis.dimmed, paint.importanceColor);

  // Label — only when the node is large enough to read at the current zoom.
  if (node.radius * scale >= 9) {
    drawNodeLabel(ctx, node, centre, emphasis.isFocused || emphasis.isPinned, colors.text);
  }

  ctx.restore();
}

export function paintNodeHit(node: PhysicsNode, color: string, ctx: CanvasRenderingContext2D): void {
  if (node.x == null || node.y == null) return;
  ctx.beginPath();
  ctx.arc(node.x, node.y, node.radius + 2, 0, Math.PI * 2);
  ctx.fillStyle = color;
  ctx.fill();
}
