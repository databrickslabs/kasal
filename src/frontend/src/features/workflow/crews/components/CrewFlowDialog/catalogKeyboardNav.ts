import type { RefObject } from 'react';

export type CatalogCardType = 'crew' | 'flow' | 'agent' | 'task';

/** Refs to the first card of each tab, so the keyboard can jump into the list. */
export interface FirstCardRefs {
  crew: RefObject<HTMLDivElement>;
  flow: RefObject<HTMLDivElement>;
  agent: RefObject<HTMLDivElement>;
  task: RefObject<HTMLDivElement>;
}

/** Cards per row at a viewport width; matches the Grid breakpoints (md=3, sm=2, xs=1). */
function cardsPerRow(width: number): number {
  if (width >= 960) return 3; // md breakpoint
  if (width >= 600) return 2; // sm breakpoint
  return 1;
}

/** Vertical arrow target: same column one row down/up, wrapping at the edges. */
function verticalTarget(key: 'ArrowUp' | 'ArrowDown', index: number, count: number, width: number): number {
  const perRow = cardsPerRow(width);
  const currentRow = Math.floor(index / perRow);
  const currentCol = index % perRow;
  if (key === 'ArrowDown') {
    const target = (currentRow + 1) * perRow + currentCol;
    // Past the last row: wrap to the same column in the first row.
    return target >= count ? currentCol : target;
  }
  if (currentRow - 1 >= 0) return (currentRow - 1) * perRow + currentCol;
  // Above the first row: the same column in the last row, or the last item.
  const target = Math.floor((count - 1) / perRow) * perRow + currentCol;
  return target >= count ? count - 1 : target;
}

/**
 * Index of the card an arrow key moves to, or undefined when the key is not an
 * arrow. The index can fall outside the list; focusing then finds no element.
 */
export function cardNavigationTarget(key: string, index: number, count: number, width: number): number | undefined {
  if (key === 'ArrowRight') return (index + 1) % count;
  if (key === 'ArrowLeft') return (index - 1 + count) % count;
  if (key === 'ArrowDown' || key === 'ArrowUp') return verticalTarget(key, index, count, width);
  return undefined;
}

/** Focuses the card carrying data-card-index for the given type and index, if rendered. */
export function focusCatalogCard(type: CatalogCardType, index: number): void {
  document.querySelector<HTMLElement>(`[data-card-index="${type}-${index}"]`)?.focus();
}

/** Focuses the first card of the active tab, if that tab has one rendered. */
export function focusFirstCardForTab(tabValue: number, refs: FirstCardRefs): void {
  const refsByTab = new Map<number, RefObject<HTMLDivElement>>([
    [0, refs.crew],
    [1, refs.agent],
    [2, refs.task],
    [3, refs.flow],
  ]);
  refsByTab.get(tabValue)?.current?.focus();
}
