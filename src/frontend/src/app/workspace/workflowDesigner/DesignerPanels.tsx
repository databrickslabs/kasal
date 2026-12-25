/**
 * The crew and flow canvases (WorkflowPanels), wired to the designer's state.
 */
import React from 'react';
import WorkflowPanels from '../WorkflowPanels';
import type { DialogManagerResult } from '../WorkflowDialogManager';
import type { CanvasViewHandlers, CrewCanvasState } from './workflowDesignerTypes';
import type { FlowCanvasState } from './hooks/useCanvasState';
import type { WorkspaceLayout } from './hooks/useWorkspaceLayout';
import type { CrewExecutionControls } from './hooks/useCrewExecutionControls';

export interface DesignerPanelsProps {
  layout: WorkspaceLayout;
  crew: CrewCanvasState;
  flow: FlowCanvasState;
  view: CanvasViewHandlers;
  execution: CrewExecutionControls;
  isDarkMode: boolean;
  dialogManager: DialogManagerResult;
}

const DesignerPanels: React.FC<DesignerPanelsProps> = ({
  layout, crew, flow, view, execution, isDarkMode, dialogManager,
}) => (
  <WorkflowPanels
    areFlowsVisible={layout.areFlowsVisible}
    showRunHistory={false}
    isDarkMode={isDarkMode}
    // Crew canvas state
    nodes={crew.nodes}
    edges={crew.edges}
    setNodes={crew.setNodes}
    setEdges={crew.setEdges}
    onNodesChange={crew.onNodesChange}
    onEdgesChange={crew.onEdgesChange}
    onConnect={crew.onConnect}
    // Flow canvas state (independent)
    flowNodes={flow.flowNodes}
    flowEdges={flow.flowEdges}
    onFlowNodesChange={flow.onFlowNodesChange}
    onFlowEdgesChange={flow.onFlowEdgesChange}
    onFlowConnect={flow.onFlowConnect}
    // Common handlers
    onSelectionChange={view.onSelectionChange}
    onPaneContextMenu={view.onPaneContextMenu}
    onCrewFlowInit={view.instances.handleCrewFlowInit}
    onFlowFlowInit={view.instances.handleFlowFlowInit}
    handleUIAwareFitView={view.handleUIAwareFitView}
    reasoningEnabled={execution.reasoningEnabled}
    setReasoningEnabled={execution.setReasoningEnabled}
    selectedModel={execution.selectedModel}
    setSelectedModel={execution.setSelectedModel}
    onOpenTutorial={() => {
      dialogManager.setIsTutorialOpen(true);
    }}
    onOpenConfiguration={() => dialogManager.setIsConfigurationDialogOpen(true)}
  />
);

export default DesignerPanels;
