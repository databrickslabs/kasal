/**
 * Types WorkflowDesigner's parts share: the state its hooks hand down.
 */
import type React from 'react';
import type { OnSelectionChangeParams } from 'reactflow';
import type { useFlowManager } from '../../../hooks/workflow/useFlowManager';
import type { useFlowInstanceHandlers } from '../WorkflowEventHandlers';

/** The crew canvas (agents and tasks), from the flow manager. */
export type CrewCanvasState = ReturnType<typeof useFlowManager>;

/** The two ReactFlow instances and their init handlers. */
export type FlowInstances = ReturnType<typeof useFlowInstanceHandlers>;

/** Canvas-wide view handlers. */
export interface CanvasViewHandlers {
  instances: FlowInstances;
  onSelectionChange: (params: OnSelectionChangeParams) => void;
  onPaneContextMenu: (event: React.MouseEvent) => void;
  handleUIAwareFitView: () => void;
}

/** The crew/flow panel divider's drag state. */
export interface PanelDragState {
  isDraggingPanel: boolean;
  setIsDraggingPanel: (dragging: boolean) => void;
}
