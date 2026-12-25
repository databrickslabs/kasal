/**
 * Dragging the divider between the crew and flow panels.
 */
import type React from 'react';

/**
 * Starts a divider drag. While dragging, the divider and the grid columns
 * are moved directly; the panel position is stored once, on release, for a
 * single re-render.
 */
export const startPanelDrag = (
  e: React.MouseEvent,
  panelPosition: number,
  setIsDraggingPanel: (dragging: boolean) => void,
  setPanelPosition: (position: number) => void,
): void => {
  e.preventDefault();

  // Get initial positions
  const container = e.currentTarget.parentElement;
  if (!container) return;
  const rect = container.getBoundingClientRect();
  const divider = e.currentTarget as HTMLElement;

  // Store initial position for optimization
  let lastPosition = panelPosition;

  const handleMouseMove = (moveEvent: MouseEvent) => {
    // Calculate new position without state update
    const newPosition = ((moveEvent.clientX - rect.left) / rect.width) * 100;
    const clampedPosition = Math.max(20, Math.min(80, newPosition));

    // Only update if position changed by at least 0.1%
    if (Math.abs(clampedPosition - lastPosition) < 0.1) return;

    // Update the position of the divider directly
    divider.style.left = `${clampedPosition}%`;

    // Update the grid template columns
    container.style.gridTemplateColumns = `${clampedPosition}% ${100 - clampedPosition}%`;

    lastPosition = clampedPosition;
  };

  const handleMouseUp = () => {
    // Only update state once at the end for a single rerender
    setIsDraggingPanel(false);
    setPanelPosition(lastPosition);

    document.removeEventListener('mousemove', handleMouseMove);
    document.removeEventListener('mouseup', handleMouseUp);
  };

  // Start drag operation
  setIsDraggingPanel(true);
  document.addEventListener('mousemove', handleMouseMove);
  document.addEventListener('mouseup', handleMouseUp);
};
