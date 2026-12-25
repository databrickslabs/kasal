/**
 * The canvases' ReactFlow instances and how the designer drives them: node
 * positioning, selection, the pane context menu, and fitting the view.
 */
import { useNodePositioning } from '../../WorkflowPanelManager';
import { useContextMenuHandlers, useFlowInstanceHandlers, useSelectionChangeHandler } from '../../WorkflowEventHandlers';
import { useUIFitView } from '../../../../hooks/workflow/useUIFitView';
import { useWorkflowLayoutEvents } from '../../../../hooks/workflow/useWorkflowLayoutEvents';
import type { CanvasViewHandlers, CrewCanvasState } from '../workflowDesignerTypes';
import type { FlowCanvasState } from './useCanvasState';
import { useNodePositioningRefs } from './useWorkspaceEvents';

interface PanelPlacement {
  isDraggingPanel: boolean;
  panelState: string;
}

export const useDesignerViewport = (
  crew: CrewCanvasState,
  flow: FlowCanvasState,
  areFlowsVisible: boolean,
  panel: PanelPlacement,
) => {
  const contextMenu = useContextMenuHandlers();
  const instances = useFlowInstanceHandlers();
  const { crewFlowInstanceRef, flowFlowInstanceRef } = instances;
  const { updateNodePositionsTimeoutRef, unmountedRef } = useNodePositioningRefs();

  useNodePositioning(
    crew.nodes,
    crew.setNodes,
    panel.isDraggingPanel,
    areFlowsVisible,
    panel.panelState,
    crew.manuallyPositionedNodes,
    crewFlowInstanceRef,
    flowFlowInstanceRef,
    updateNodePositionsTimeoutRef,
    unmountedRef
  );

  const onSelectionChange = useSelectionChangeHandler(crew.setSelectedEdges);

  // FitView hooks: UI-aware and internal
  const { handleUIAwareFitView, handleFitViewToNodesInternal } = useUIFitView({
    nodes: crew.nodes,
    crewFlowInstanceRef,
    flowFlowInstanceRef,
  });

  // Register layout-related global events and initial viewport behavior
  useWorkflowLayoutEvents({
    nodes: crew.nodes,
    edges: crew.edges,
    setNodes: crew.setNodes,
    setEdges: crew.setEdges,
    flowNodes: flow.flowNodes,
    flowEdges: flow.flowEdges,
    setFlowNodes: flow.setFlowNodes,
    setFlowEdges: flow.setFlowEdges,
    areFlowsVisible,
    crewFlowInstanceRef,
    flowFlowInstanceRef,
    handleUIAwareFitView,
    handleFitViewToNodesInternal,
  });

  const view: CanvasViewHandlers = {
    instances,
    onSelectionChange,
    onPaneContextMenu: contextMenu.handlePaneContextMenu,
    handleUIAwareFitView,
  };
  return { view, contextMenu };
};
